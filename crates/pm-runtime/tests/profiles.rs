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
fn tail_v2_uses_weekly_calibration_and_starts_in_observation_mode() {
    let config = RuntimeConfig::load_readonly(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs/predict-tail-v2.json"),
    )
    .unwrap();
    assert_eq!(config.model_kind, ModelKind::ActivityFhs);
    assert!(config.pricing_artifact.ends_with("models/v2/shape"));
    assert!(
        config.factor_models.runs[0]
            .artifact
            .ends_with("models/v2/width")
    );
    assert_eq!(
        serde_json::to_value(config.fhs_calibration).unwrap(),
        "weekly"
    );
    assert_eq!(config.strategy_name, pm_strategies::TAIL_V2);
    let pm_strategies::StrategyConfig::TailV2(c) = config.strategy_config().unwrap() else {
        panic!("expected Tail V2");
    };
    assert_eq!(c, pm_strategies::TailV2Config::default());
    assert!(!config.execution_available() && !config.predict_execution.enabled);
    assert!(!config.order_submission_enabled && config.predict_execution.dry_run);
    assert!(config.state_dir.as_ref().unwrap().ends_with("tail-v2"));
}

#[test]
fn tail_v3_uses_weekly_calibration_and_starts_in_observation_mode() {
    let config = RuntimeConfig::load_readonly(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs/predict-tail-v3.json"),
    )
    .unwrap();
    assert_eq!(config.model_kind, ModelKind::ActivityFhs);
    assert!(config.pricing_artifact.ends_with("models/v2/shape"));
    assert!(
        config.factor_models.runs[0]
            .artifact
            .ends_with("models/v2/width")
    );
    assert_eq!(
        serde_json::to_value(config.fhs_calibration).unwrap(),
        "weekly"
    );
    assert_eq!(config.strategy_name, pm_strategies::TAIL_V3);
    let pm_strategies::StrategyConfig::TailV3(c) = config.strategy_config().unwrap() else {
        panic!("expected Tail V3");
    };
    assert_eq!(c, pm_strategies::TailV3Config::default());
    assert!(!config.execution_available() && !config.predict_execution.enabled);
    assert!(!config.order_submission_enabled && config.predict_execution.dry_run);
    assert!(config.state_dir.as_ref().unwrap().ends_with("tail-v3"));
}

#[test]
fn maker_v2_profile_selects_the_ladder_without_enabling_orders() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../configs/predict-maker-v2.json");
    let config = RuntimeConfig::load_readonly(path).unwrap();
    assert_eq!(config.model_kind, ModelKind::ActivityFhs);
    assert!(config.pricing_artifact.ends_with("models/v2/shape"));
    assert!(
        config.factor_models.runs[0]
            .artifact
            .ends_with("models/v2/width")
    );
    assert!(
        config
            .state_dir
            .as_ref()
            .unwrap()
            .ends_with("maker-v2-ladder")
    );
    assert!(!config.execution_available() && !config.predict_execution.enabled);
    assert!(!config.order_submission_enabled && config.predict_execution.dry_run);
    assert!(config.strategy_recording.enabled);
    assert_eq!(config.strategy_name, pm_strategies::SYMMETRIC_MAKER_V2);
    let pm_strategies::StrategyConfig::MakerV2(c) = config.strategy_config().unwrap() else {
        panic!("expected the multi-level strategy");
    };
    assert_eq!(c, pm_strategies::SymmetricMakerV2Config::default());
}

#[test]
fn maker_v2_obi_profile_matches_the_three_level_replay_and_cannot_submit() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../configs/predict-maker-v2-obi.json");
    let config = RuntimeConfig::load_readonly(path).unwrap();
    assert_eq!(config.model_kind, ModelKind::ActivityFhs);
    assert!(!config.execution_available() && !config.predict_execution.enabled);
    assert!(!config.order_submission_enabled && config.predict_execution.dry_run);
    assert!(config.state_dir.as_ref().unwrap().ends_with("maker-v2-obi"));
    let pm_strategies::StrategyConfig::MakerV2(c) = config.strategy_config().unwrap() else {
        panic!("expected Maker V2");
    };
    assert_eq!(
        c,
        pm_strategies::SymmetricMakerV2Config {
            levels: 3,
            net_cap: 30.,
            obi_threshold: Some(0.),
            full_cap_edge: Some(0.08),
            reduce_edge: Some(0.),
            reduce_levels: Some(3),
            min_pair_profit: Some(0.01),
            ..Default::default()
        }
    );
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
    assert_eq!(prices.latest_spot().unwrap().obi, None);
    for (i, (sizes, expected)) in [
        (r#""B":"3","A":"1""#, Some(0.5)),
        (r#""B":"1","A":"3""#, Some(-0.5)),
        (r#""B":"0","A":"0""#, None),
        (r#""B":"1","A":"-1""#, None),
    ]
    .into_iter()
    .enumerate()
    {
        let t = now + i as i64 + 1;
        let raw =
            format!(r#"{{"stream":"btcusdt@bookTicker","data":{{"b":"1","a":"2",{sizes}}}}}"#);
        let event = pm_market_data::sources::binance::parse(&raw, "test", t)
            .unwrap()
            .pop()
            .unwrap();
        let CanonicalEvent::Quote(q) = event.event else {
            panic!()
        };
        assert!(prices.receive_quote(&q, t).unwrap());
        assert_eq!(prices.latest_spot().unwrap().obi, expected);
    }
}
