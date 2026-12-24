//! 使用冻结的 V2 工件和逐事件输入，覆盖行情解析、同帧定价及报价修正。
use super::{common, instruments::instrument_map};
use crate::{
    adjustments::MarketAdjustments,
    config::RuntimeConfig,
    live::RuntimeInputs,
    models::{SnapshotPrice, Tick, price_on_tick},
};
use anyhow::{Result, ensure};
use pm_contracts::Pricer;
use pm_models::{NS_PER_SECOND, rv::ActivityContext};
use serde_json::{Value, json};

#[test]
#[ignore = "需要 PM_ADJUSTMENT_CONFIG 指向使用 20261221 工件的 F 运行配置"]
fn frozen_adjustment_profiles_match_each_tick() -> Result<()> {
    let cfg = RuntimeConfig::load_readonly(std::env::var("PM_ADJUSTMENT_CONFIG")?)?;
    let rows: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/predict/pricing-20261221.json"
    ))?;
    let start = rows["marketStartSecUtc"].as_i64().unwrap() * NS_PER_SECOND;
    let strike = rows["strike"].as_f64().unwrap();
    let expiry = start + rows["durationSec"].as_i64().unwrap() * NS_PER_SECOND;
    let venue = serde_json::from_value(
        json!({"slug":"sample","market_id":"market","category_id":"456","start_ns":start,
        "expiry_ns":expiry,"yes_id":"yes","no_id":"no","price_feed_id":1,"symbol":"btcusdt",
        "decimal_precision":2,"trading_enabled":false}),
    )?;
    let RuntimeInputs {
        mut pricing,
        sources,
        ..
    } = RuntimeInputs::load(&cfg)?;
    let mut wrong = cfg.clone();
    wrong
        .pricing_adjustments
        .dynamic_width
        .as_mut()
        .unwrap()
        .reference = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../configs/width-reference-20261122.json");
    assert!(MarketAdjustments::load(&wrong, &pricing).is_err());
    let mut snap = sources.assembler(instrument_map(&venue, strike, start)?)?;
    let mut unquoted = MarketAdjustments::load(&cfg, &pricing)?;
    let mut plans = Vec::new();
    for id in ["A", "B", "C", "D", "E", "F"] {
        let mut profile = cfg.clone();
        let a = &mut profile.pricing_adjustments;
        let spot = a.spot_obi.as_mut().unwrap();
        spot.enabled = id != "A";
        if id == "B" {
            spot.depth_half_life_ms = 0;
            spot.tolerance_cents = 0.;
        }
        a.market_bias.as_mut().unwrap().enabled = matches!(id, "E" | "F");
        a.dynamic_width.as_mut().unwrap().enabled = matches!(id, "D" | "F");
        let state = MarketAdjustments::load(&profile, &pricing)?;
        assert_eq!(state.is_none(), id == "A");
        plans.push((id, state));
    }
    let mut m = common::context(0.5, 0.5).market;
    m.strike = strike;
    m.expiry_ns = expiry;
    m.pricing_horizon_lag_ns = 0;
    m.book_age_ns = 0;
    let items = rows["rows"].as_array().unwrap();
    ensure!(!items.is_empty());
    for r in items {
        let t = start + r["ms"].as_i64().unwrap() * 1_000_000;
        m.timestamp_ns = t;
        m.spot = r["spot"].as_f64().unwrap();
        m.yes_bid = r["yesBid"].as_f64().unwrap();
        m.yes_ask = r["yesAsk"].as_f64().unwrap();
        if let Some(q) = r["spotQty"].as_array() {
            let msg = json!({"stream":"btcusdt@bookTicker","data":{"u":t,"a":m.spot,"b":m.spot,"B":q[0],"A":q[1]}});
            let event = pm_market_data::sources::binance::parse(&msg.to_string(), "test", t)?
                .pop()
                .unwrap();
            snap.receive(event.event)?;
        }
        let stream = snap.price_stream();
        m.spot_obi = stream.latest_spot().unwrap().obi;
        m.spot_age_ns = stream.snapshot(t).spot_age_ns;
        assert!((stream.smoothed_obi(t).unwrap() - r["smoothObi"].as_f64().unwrap()).abs() < 1e-12);
        let source = start + r["rvSourceOffsetSec"].as_i64().unwrap() * NS_PER_SECOND;
        let mut cache = pricing.rv_runtime.cache_snapshot();
        cache.latest_bar_ns = Some(source);
        cache.history_rows = cache.metadata.required_history_rows;
        cache.prediction_timestamp_ns = Some(source);
        cache.activity = Some(ActivityContext {
            changes_60: rows["changes60"].as_u64().unwrap() as u32,
            source_time_ns: source + NS_PER_SECOND,
            frame_revision: 1,
        });
        cache.values = cache
            .metadata
            .horizons
            .iter()
            .map(|h| (*h, r["rvMean"].as_f64().unwrap()))
            .collect();
        cache.raw_values = cache.values.clone();
        pricing.rv_runtime.apply_cache(cache)?;
        let original = pricing.price(&m)?;
        // 同一条现货流没有任何合约行情，实际更新与定时复核都应能算出 F。
        assert!(snap.snapshot(t)?.is_none());
        let market_trigger = snap.take_trigger();
        let (only, reason) = snap.snapshot_for_pricing_only(t, market_trigger).unwrap();
        assert_eq!(reason, "yes_book_missing");
        let SnapshotPrice::Ready(price) = price_on_tick(
            &mut pricing,
            None,
            &snap,
            &only,
            unquoted.as_mut(),
            Tick {
                now: t,
                refresh: false,
                market_trigger,
            },
        )?
        else {
            panic!("missing price without book at {t}")
        };
        assert_eq!(price.base_up_probability, Some(original.up_probability));
        assert_eq!(price.down_probability, 1. - price.up_probability);
        let diag = &price.pricing_diagnostics.as_ref().unwrap()["adjustments"];
        assert_eq!(diag["mid_missing"], true);
        assert_eq!(diag["market_bias"], 0.);
        for (id, state) in &mut plans {
            let SnapshotPrice::Ready(p) = price_on_tick(
                &mut pricing,
                None,
                &snap,
                &m,
                state.as_mut(),
                Tick {
                    now: t,
                    refresh: false,
                    market_trigger: true,
                },
            )?
            else {
                panic!("missing quote")
            };
            let expected = r["probability"][*id].as_f64().unwrap();
            assert!(
                (p.up_probability - expected).abs() < 1e-12,
                "{id} at {t}: {} vs {expected}",
                p.up_probability
            );
            if *id == "F" {
                let d = p.pricing_diagnostics.as_ref().unwrap();
                for (actual, expected) in [
                    (&d["nominal"]["p0"], &r["p0"]),
                    (&d["nominal"]["k"], &r["k"]),
                    (&d["adjustments"]["market_bias"], &r["marketBias"]),
                    (&d["adjustments"]["width_scale"], &r["widthScale"]),
                    (&d["adjustments"]["width_delta"], &r["widthDelta"]),
                ] {
                    assert!((actual.as_f64().unwrap() - expected.as_f64().unwrap()).abs() < 1e-12);
                }
            }
            assert_eq!(p.down_probability, 1. - p.up_probability);
            assert_eq!(p.raw_up_probability, original.raw_up_probability);
            if *id == "A" {
                assert_eq!(p, original);
                assert_eq!(serde_json::to_vec(&p)?, serde_json::to_vec(&original)?);
            } else {
                assert_eq!(p.base_up_probability, Some(original.up_probability));
            }
        }
    }
    Ok(())
}
