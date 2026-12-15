use pm_contracts::CanonicalEvent;
use pm_runtime::config::{ModelKind, RuntimeConfig};
use serde_json::{Value, json};

#[test]
fn profiles_select_independent_point_models_with_trading_disabled() {
    for (version, raw, kind) in [
        (
            "v2",
            include_str!("../../../configs/predict.json"),
            ModelKind::ActivityFhs,
        ),
        (
            "v1",
            include_str!("../../../configs/predict-v1.json"),
            ModelKind::HarFhs,
        ),
    ] {
        let config: RuntimeConfig = serde_json::from_str(raw).unwrap();
        config.validate_venue(false).unwrap();
        assert!(!config.execution_available());
        assert!(!config.predict_execution.enabled);
        assert_eq!(config.model_kind, kind);
        assert_eq!(config.factor_models.rv_run.as_deref(), Some("rv"));
        assert_eq!(config.factor_models.runs.len(), 1);
        assert!(
            config.factor_models.runs[0]
                .artifact
                .ends_with(format!("{version}/width"))
        );
        assert!(
            config
                .pricing_artifact
                .ends_with(format!("{version}/shape"))
        );
        assert!(config.state_dir.unwrap().ends_with(version));
        let mut invalid: Value = serde_json::from_str(raw).unwrap();
        invalid["venue"] = json!("unsupported");
        assert!(serde_json::from_value::<RuntimeConfig>(invalid).is_err());
    }
}

#[test]
fn direct_price_obeys_visibility_and_freshness() {
    let config: RuntimeConfig =
        serde_json::from_str(include_str!("../../../configs/predict.json")).unwrap();
    let snapshot = config.snapshot_config();
    let age = snapshot.max_bbo_age_ns;
    let mut prices = pm_nautilus::pricing_input::PricingPriceStream::new(
        "btc".into(),
        "BTCUSDT.BINANCE".into(),
        snapshot,
    )
    .unwrap();
    let now = 1_700_000_000_000_000_000;
    let event = pm_market_data::sources::binance::parse(
        r#"{"stream":"btcusdt@bookTicker","data":{"u":1,"b":"99999","a":"100003"}}"#,
        "test",
        now,
    )
    .unwrap()
    .pop()
    .unwrap();
    let CanonicalEvent::Quote(q) = event.event else {
        panic!()
    };
    prices.receive_quote(&q, now).unwrap();
    assert!(prices.current(now - 1).is_err());
    assert_eq!(prices.current(now).unwrap().value, 100001.);
    assert_eq!(prices.snapshot(now).spot, 100001.);
    assert!(prices.current(now + age + 1).is_err());
}
