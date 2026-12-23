#![allow(dead_code)]

use pm_contracts::*;

pub const SECOND: i64 = 1_000_000_000;

pub fn context(up: f64, raw_up: f64) -> DecisionContext {
    DecisionContext {
        market: MarketSnapshot {
            timestamp_ns: 250 * SECOND,
            symbol: "btc".into(),
            market_id: "market".into(),
            yes_instrument_id: "yes.PREDICT".into(),
            no_instrument_id: "no.PREDICT".into(),
            expiry_ns: 300 * SECOND,
            spot: 100_000.0,
            spot_obi: None,
            strike: 100_000.0,
            yes_bid: 0.49,
            yes_ask: 0.50,
            no_bid: 0.50,
            no_ask: 0.51,
            yes_bid_depth: None,
            no_bid_depth: None,
            pricing_horizon_lag_ns: 0,
            spot_timestamp_ns: 0,
            spot_age_ns: 0,
            book_timestamp_ns: 0,
            book_age_ns: 0,
            elapsed_seconds: 0.0,
            tick_size: Some(0.01),
            quantity_increment: Some(0.01),
            min_order_quantity: None,
        },
        pricing: PricingResult {
            timestamp_ns: 250 * SECOND,
            market_id: "market".into(),
            up_probability: up,
            down_probability: 1.0 - up,
            base_up_probability: None,
            raw_up_probability: raw_up,
            raw_down_probability: 1.0 - raw_up,
            rv_mean: 1e-8,
            raw_rv_mean: 1e-8,
            z_threshold: 0.0,
            raw_z_threshold: 0.0,
            model_version: "test".into(),
            predicted_total_rv: 0.0,
            raw_predicted_total_rv: 0.0,
            rv_floor_applied: false,
            rv_timestamp_ns: 0,
            rv_lag_ns: 0,
            pricing_diagnostics: None,
        },
        execution: ExecutionSnapshot {
            timestamp_ns: 250 * SECOND,
            market_id: "market".into(),
            yes_position_qty: 0.0,
            no_position_qty: 0.0,
            unpaired_max_cost: None,
            pending_yes_qty: 0.0,
            pending_no_qty: 0.0,
            rollback_yes_qty: 0.0,
            rollback_no_qty: 0.0,
            free_collateral: 100.0,
            opening_allowed: true,
            pending_close: false,
            pending_reduce_yes_qty: 0.0,
            pending_reduce_no_qty: 0.0,
        },
    }
}

pub fn update(status: OrderEventStatus, id: &str, timestamp: i64) -> OrderUpdate {
    OrderUpdate {
        market_id: "market".into(),
        instrument_id: "yes.PREDICT".into(),
        client_order_id: id.into(),
        status,
        ts_event_ns: timestamp - 10,
        ts_init_ns: timestamp,
        filled_quantity: 0.0,
        fill_correction: None,
        average_fill_price: None,
        reason: String::new(),
    }
}

pub fn approx(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() <= 1e-11 * expected.abs().max(1.0),
        "actual={actual:?}, expected={expected:?}"
    );
}

pub fn assert_json_close(actual: &serde_json::Value, expected: &serde_json::Value) {
    use serde_json::Value;
    match (actual, expected) {
        (Value::Number(a), Value::Number(b)) if a.is_f64() || b.is_f64() => {
            approx(a.as_f64().unwrap(), b.as_f64().unwrap())
        }
        (Value::Object(a), Value::Object(b)) => {
            // 行情指纹启用 preserve_order 后，JSON 对象仍按键集合与字段值比较。
            assert_eq!(
                a.keys().collect::<std::collections::BTreeSet<_>>(),
                b.keys().collect::<std::collections::BTreeSet<_>>()
            );
            for (key, value) in a {
                assert_json_close(value, &b[key]);
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            assert_eq!(a.len(), b.len());
            for (a, b) in a.iter().zip(b) {
                assert_json_close(a, b);
            }
        }
        _ => assert_eq!(actual, expected),
    }
}
