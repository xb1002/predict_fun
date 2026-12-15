use anyhow::Result;
use nautilus_model::{
    enums::AssetClass,
    identifiers::{InstrumentId, Symbol},
    instruments::{BinaryOption, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use pm_contracts::MarketContext;
use pm_market_data::sources::predict::PredictMarket;
use pm_nautilus::mapping::{InstrumentMap, nanos};

pub fn instrument_map(m: &PredictMarket, strike: f64, now: i64) -> Result<InstrumentMap> {
    let context = MarketContext {
        market_id: m.market_id.clone(),
        symbol: "btc".into(),
        yes_instrument_id: m.yes_id.clone(),
        no_instrument_id: m.no_id.clone(),
        start_ns: m.start_ns,
        expiry_ns: m.expiry_ns,
        strike,
        tick_size: Some(m.tick_size()),
        quantity_increment: Some(0.01),
        min_order_quantity: Some(0.01),
    };
    let instrument = |id: &str, outcome: &str| -> Result<InstrumentAny> {
        Ok(InstrumentAny::BinaryOption(
            BinaryOption::builder()
                .instrument_id(InstrumentId::from(format!("{id}.PREDICT").as_str()))
                .raw_symbol(Symbol::from(id))
                .asset_class(AssetClass::Alternative)
                .currency(Currency::USDT())
                .activation_ns(nanos(m.start_ns)?)
                .expiration_ns(nanos(m.expiry_ns)?)
                .price_precision(m.decimal_precision as u8)
                .size_precision(16)
                .price_increment(Price::new(m.tick_size(), m.decimal_precision as u8))
                .size_increment(Quantity::new(0.01, 16))
                .outcome(outcome.into())
                .description(m.slug.as_str().into())
                .ts_event(nanos(now)?)
                .ts_init(nanos(now)?)
                .build()?,
        ))
    };
    // 0.01 是公开界面的观察候选精度，非执行签名约束。
    InstrumentMap::from_instruments(
        context,
        instrument(&m.yes_id, "Up")?,
        instrument(&m.no_id, "Down")?,
        "BTCUSDT.BINANCE",
        "BTCUSDT.BINANCE".into(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn real_public_share_precision_survives_native_mapping() {
        let m = PredictMarket {
            slug: "btc-updown-5m-1700000100".into(),
            market_id: "123".into(),
            category_id: "456".into(),
            start_ns: 1_700_000_100_000_000_000,
            expiry_ns: 1_700_000_400_000_000_000,
            yes_id: "1001".into(),
            no_id: "1002".into(),
            price_feed_id: 1,
            symbol: "btcusdt".into(),
            decimal_precision: 2,
            trading_enabled: true,
            condition_id: None,
            yes_token_id: None,
            no_token_id: None,
            fee_rate_bps: None,
        };
        let map = instrument_map(&m, 100., m.start_ns).unwrap();
        let text=serde_json::json!({"type":"M","topic":"predictOrderbook/123","data":{"marketId":123,"version":1,"updateTimestampMs":1700000101000_i64,"bids":[[0.49,459.2358264150943]],"asks":[[0.51,459.2358264150943]]}}).to_string();
        let pm_market_data::sources::predict::Message::Books(events) =
            pm_market_data::sources::predict::parse_message(
                &text,
                &[m],
                "test",
                1_700_000_101_000_000_000,
            )
            .unwrap()
        else {
            panic!()
        };
        for e in events {
            assert!(pm_nautilus::mapping::map_event(&map, &e.event).is_ok());
        }
    }
}
