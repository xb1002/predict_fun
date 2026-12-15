use pm_contracts::{CanonicalEvent, Validate};
use pm_market_data::sources::binance;
use serde_json::json;

#[test]
fn ws_rest_and_raw_reprojection_preserve_v2_bar_fields() {
    let raw = json!({"stream":"btcusdt@kline_1s", "data":{"k":{
        "x":true,"t":1700000000000_i64,"o":"10","h":"12","l":"9",
        "c":"11","v":"3","n":7,"V":"1.25"}}});
    let ws = binance::parse(&raw.to_string(), "test", 1700000001000000000).unwrap();
    let rest = binance::backfill_event(
        "btcusdt",
        &json!([
            1700000000000_i64,
            "10",
            "12",
            "9",
            "11",
            "3",
            1700000000999_i64,
            "0",
            7,
            "1.25"
        ]),
        1700000001000000000,
    )
    .unwrap();
    let (CanonicalEvent::Bar(a), CanonicalEvent::Bar(b)) = (&ws[0].event, &rest.event) else {
        panic!()
    };
    assert_eq!(
        (
            a.open_price,
            a.close_price,
            a.range_sq,
            a.trades,
            a.taker_buy_volume
        ),
        (
            b.open_price,
            b.close_price,
            b.range_sq,
            b.trades,
            b.taker_buy_volume
        )
    );
    assert_eq!(a.range_sq, Some((12_f64 / 9.).ln().powi(2)));
    let mut old = serde_json::to_value(a).unwrap();
    for field in ["range_sq", "trades", "taker_buy_volume"] {
        old.as_object_mut().unwrap().remove(field);
    }
    let old: pm_contracts::BarEvent = serde_json::from_value(old).unwrap();
    old.validate().unwrap();
    assert!(old.trades.is_none());
    let mut invalid = raw.clone();
    invalid["data"]["k"]["V"] = json!("4");
    assert!(binance::parse(&invalid.to_string(), "test", 1).is_err());
    invalid = raw.clone();
    invalid["data"]["k"]["n"] = json!(-1);
    assert!(binance::parse(&invalid.to_string(), "test", 1).is_err());
    for closed in [json!(false), json!("false"), json!(null)] {
        invalid = raw.clone();
        invalid["data"]["k"]["x"] = closed;
        assert!(
            binance::parse(&invalid.to_string(), "test", 1)
                .unwrap()
                .is_empty()
        );
    }
}
