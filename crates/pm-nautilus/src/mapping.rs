use std::collections::BTreeMap;

use anyhow::{Result, bail, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{Bar, BarType, BookOrder, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, OrderSide},
    identifiers::{InstrumentId, TradeId},
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};
use pm_contracts::{CanonicalEvent, MarketContext, Outcome, Validate};
use serde::{Deserialize, Serialize};

pub fn nanos(value: i64) -> Result<UnixNanos> {
    Ok(UnixNanos::from(u64::try_from(value)?))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InstrumentMap {
    pub context: MarketContext,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_confirmation: Option<pm_pricing::confirmation::BaselineConfirmation>,
    pub yes: InstrumentAny,
    pub no: InstrumentAny,
    pub spot_id: InstrumentId,
    pub spot_price_precision: u8,
    pub spot_size_precision: u8,
    aliases: BTreeMap<String, (InstrumentId, u8, u8)>,
}

impl InstrumentMap {
    pub fn accepts(&self, event: &CanonicalEvent) -> bool {
        let alias = match event {
            CanonicalEvent::Quote(e) => &e.instrument_id,
            CanonicalEvent::Bar(e) => &e.instrument_id,
            CanonicalEvent::OrderBookSnapshot(e) => &e.instrument_id,
            CanonicalEvent::OrderBookDelta(e) => &e.instrument_id,
            CanonicalEvent::Trade(e) => &e.instrument_id,
            CanonicalEvent::OraclePrice(e) => {
                return oracle_matches(&e.symbol, &self.context.symbol);
            }
            CanonicalEvent::MarketResolved(e) => return self.accepts_resolution(e),
        };
        self.aliases.contains_key(alias)
    }
    pub(crate) fn accepts_resolution(&self, event: &pm_contracts::MarketResolvedEvent) -> bool {
        if event.market_id == self.context.market_id {
            return true;
        }
        // 兼容旧采集日志中的 condition ID，但必须同时匹配 slug 和两腿元数据。
        // 不能用字符串前缀判断，否则相近 condition 或错误路由可能误结算市场。
        event.envelope.key == self.context.market_id
            && [&self.yes, &self.no].iter().all(|instrument| {
                matches!(instrument, InstrumentAny::BinaryOption(option)
                    if option.info.as_ref().and_then(|info| info.get_str("condition_id"))
                        == Some(event.market_id.as_str()))
            })
    }

    pub fn from_instruments(
        context: MarketContext,
        yes: InstrumentAny,
        no: InstrumentAny,
        spot_alias: &str,
        spot_id: InstrumentId,
    ) -> Result<Self> {
        context.validate()?;
        ensure!(yes.id() != no.id(), "invalid outcome pair");
        ensure!(
            context
                .tick_size
                .is_some_and(|t| (t - yes.price_increment().as_f64()).abs() < 1e-12)
                && yes.price_increment() == no.price_increment(),
            "context tick mismatch"
        );
        if let Some(step) = context.quantity_increment {
            ensure!(
                (step - yes.size_increment().as_f64()).abs() < 1e-12,
                "context quantity increment mismatch"
            );
        }
        let mut aliases = BTreeMap::new();
        for (alias, instrument) in [
            (&context.yes_instrument_id, &yes),
            (&context.no_instrument_id, &no),
        ] {
            ensure!(
                aliases
                    .insert(
                        alias.clone(),
                        (
                            instrument.id(),
                            instrument.price_precision(),
                            instrument.size_precision()
                        )
                    )
                    .is_none(),
                "duplicate instrument alias"
            );
            aliases.insert(
                instrument.id().to_string(),
                (
                    instrument.id(),
                    instrument.price_precision(),
                    instrument.size_precision(),
                ),
            );
        }
        ensure!(
            !aliases.contains_key(spot_alias),
            "spot alias collides with outcome"
        );
        aliases.insert(spot_alias.into(), (spot_id, 8, 8));
        aliases.insert(spot_id.to_string(), (spot_id, 8, 8));
        Ok(Self {
            context,
            baseline_confirmation: None,
            yes,
            no,
            spot_id,
            spot_price_precision: 8,
            spot_size_precision: 8,
            aliases,
        })
    }

    pub fn resolve(&self, alias: &str) -> Result<(InstrumentId, u8, u8)> {
        self.aliases
            .get(alias)
            .copied()
            .ok_or_else(|| anyhow::anyhow!("unknown instrument: {alias}"))
    }

    pub fn outcome(&self, id: InstrumentId) -> Result<Outcome> {
        if id == self.yes.id() {
            Ok(Outcome::Yes)
        } else if id == self.no.id() {
            Ok(Outcome::No)
        } else {
            bail!("instrument is not an outcome: {id}")
        }
    }
}

#[derive(Clone, Debug)]
pub enum NativeEvent {
    Quote(QuoteTick),
    Book(OrderBookDeltas),
    Bar(Bar),
    Trade(TradeTick),
    // Oracle 和 resolution 保留领域类型，避免冒充可成交行情。
    Domain(CanonicalEvent),
}

pub fn visible_at(event: &CanonicalEvent) -> i64 {
    let e = event.envelope();
    e.ts_init_ns.max(e.ts_event_ns)
}
pub fn oracle_matches(symbol: &str, context_symbol: &str) -> bool {
    pm_pricing::pricing_input::oracle_matches(symbol, context_symbol)
}

pub fn map_event(map: &InstrumentMap, event: &CanonicalEvent) -> Result<NativeEvent> {
    event.validate()?;
    let e = event.envelope();
    let ts_event = nanos(e.ts_event_ns)?;
    let ts_init = nanos(e.ts_init_ns)?;
    let price = |value: f64, precision| -> Result<Price> {
        let p = Price::new(value, precision);
        ensure!((p.as_f64() - value).abs() < 1e-10, "price loses precision");
        Ok(p)
    };
    let qty = |value: f64, precision| -> Result<Quantity> {
        let q = Quantity::new(value, precision);
        ensure!(
            (q.as_f64() - value).abs() < 1e-10,
            "quantity loses precision"
        );
        Ok(q)
    };
    let side = |s| match s {
        pm_contracts::OrderSide::Buy => OrderSide::Buy,
        pm_contracts::OrderSide::Sell => OrderSide::Sell,
    };
    let sequence = |s: Option<i64>| -> Result<u64> { Ok(u64::try_from(s.unwrap_or(0))?) };
    match event {
        CanonicalEvent::Quote(q) => {
            let (id, p, s) = map.resolve(&q.instrument_id)?;
            ensure!(q.bid <= q.ask, "crossed quote");
            // canonical quote 无数量；0 表示未知，不虚构可成交深度。
            Ok(NativeEvent::Quote(QuoteTick::new_checked(
                id,
                price(q.bid, p)?,
                price(q.ask, p)?,
                qty(0.0, s)?,
                qty(0.0, s)?,
                ts_event,
                ts_init,
            )?))
        }
        CanonicalEvent::OrderBookSnapshot(book) => {
            let (id, p, s) = map.resolve(&book.instrument_id)?;
            let seq = sequence(book.sequence)?;
            let mut deltas = vec![OrderBookDelta::clear(id, seq, ts_event, ts_init)];
            for (levels, side) in [(&book.bids, OrderSide::Buy), (&book.asks, OrderSide::Sell)] {
                for level in levels.iter().filter(|l| l.quantity > 0.0) {
                    deltas.push(OrderBookDelta::new_checked(
                        id,
                        BookAction::Add,
                        BookOrder::new(side, price(level.price, p)?, qty(level.quantity, s)?, 0),
                        0,
                        seq,
                        ts_event,
                        ts_init,
                    )?);
                }
            }
            deltas.last_mut().unwrap().flags |= 128;
            Ok(NativeEvent::Book(OrderBookDeltas::new(id, deltas)))
        }
        CanonicalEvent::OrderBookDelta(d) => {
            let (id, p, s) = map.resolve(&d.instrument_id)?;
            let action = if d.quantity == 0.0 {
                BookAction::Delete
            } else {
                BookAction::Update
            };
            Ok(NativeEvent::Book(OrderBookDeltas::new(
                id,
                vec![OrderBookDelta::new_checked(
                    id,
                    action,
                    BookOrder::new(side(d.side), price(d.price, p)?, qty(d.quantity, s)?, 0),
                    128,
                    sequence(d.sequence)?,
                    ts_event,
                    ts_init,
                )?],
            )))
        }
        CanonicalEvent::Bar(b) => {
            let (id, p, s) = map.resolve(&b.instrument_id)?;
            let bar_type: BarType = format!("{id}-1-SECOND-LAST-EXTERNAL").parse()?;
            let close = b.close_price.unwrap_or(b.open_price);
            Ok(NativeEvent::Bar(Bar::new_checked(
                bar_type,
                price(b.open_price, p)?,
                price(b.high_price.unwrap_or(b.open_price.max(close)), p)?,
                price(b.low_price.unwrap_or(b.open_price.min(close)), p)?,
                price(close, p)?,
                qty(b.volume, s)?,
                ts_event,
                ts_init,
            )?))
        }
        CanonicalEvent::Trade(t) => {
            let (id, p, s) = map.resolve(&t.instrument_id)?;
            ensure!(map.outcome(id)? == t.outcome, "trade outcome mismatch");
            let aggressor = match t.aggressor_side {
                pm_contracts::OrderSide::Buy => AggressorSide::Buy,
                pm_contracts::OrderSide::Sell => AggressorSide::Sell,
            };
            // canonical ID 包含来源/合约等信息，可能超过 Nautilus TradeId 的 36 字节上限。
            let trade_id = if e.event_id.is_ascii() && e.event_id.len() <= 36 {
                TradeId::new_checked(&e.event_id)?
            } else {
                use blake2::{Blake2b, Digest, digest::consts::U16};
                let digest = Blake2b::<U16>::digest(e.event_id.as_bytes());
                let compact: String = digest.iter().map(|b| format!("{b:02x}")).collect();
                TradeId::new_checked(compact)?
            };
            Ok(NativeEvent::Trade(TradeTick::new(
                id,
                price(t.price, p)?,
                qty(t.quantity, s)?,
                aggressor,
                trade_id,
                ts_event,
                ts_init,
            )))
        }
        _ => Ok(NativeEvent::Domain(event.clone())),
    }
}
