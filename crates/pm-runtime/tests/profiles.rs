use pm_contracts::CanonicalEvent;
use pm_runtime::config::{ModelKind, RuntimeConfig};
use serde_json::{Value, json};

#[test]
fn predict_public_rest_defaults_to_dedicated_api_and_keeps_verified_hosts() {
    use pm_market_data::config::PredictConfig;

    let dedicated = "https://api.d.predict.fun/v1";
    let mut public: PredictConfig = serde_json::from_value(json!({"enabled":true})).unwrap();
    public.validate().unwrap();
    assert_eq!(public.api_base_url, dedicated);
    assert_eq!(public.ws_url, "wss://ws.predict.fun/ws");
    let data: pm_market_data::LiveConfig =
        serde_json::from_str(include_str!("../../../configs/data.json")).unwrap();
    let configured = data.predict_public.unwrap();
    configured.validate().unwrap();
    assert_eq!(configured.api_base_url, dedicated);
    assert_eq!(
        pm_live_evaluation::settlement::predict::Config::default().api_url,
        dedicated
    );
    public.api_base_url = "https://api.predict.fun/v1".into();
    public.validate().unwrap();
    for url in [
        "http://api.d.predict.fun/v1",
        "https://api.d.predict.fun.example.org/v1",
        "https://api.d.predict.fun/v1?key=1",
    ] {
        public.api_base_url = url.into();
        assert!(public.validate().is_err());
    }
}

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
fn maker_v2_opening_batch_profile_is_isolated_and_cannot_submit() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs");
    let config = RuntimeConfig::load_readonly(dir.join("predict-maker-v2-f-batch.json")).unwrap();
    assert!(!config.execution_available() && !config.predict_execution.enabled);
    assert!(!config.order_submission_enabled && config.predict_execution.dry_run);
    assert!(
        config
            .state_dir
            .as_ref()
            .unwrap()
            .ends_with("maker-v2-f-batch")
    );
    assert!(config.pricing_adjustments.bias());
    let pm_strategies::StrategyConfig::MakerV2(c) = config.strategy_config().unwrap() else {
        panic!("expected Maker V2");
    };
    assert_eq!(c.opening_batch_levels, Some(3));
    assert_eq!(c.max_open_exposure, Some(15.));
    assert_eq!(
        (c.order_quantity, c.net_cap, c.side_cap),
        (5., 5., Some(15.))
    );
    assert_eq!((c.start_edge, c.obi_threshold), (0.03, Some(0.)));
    assert_eq!((c.reduce_levels, c.reduce_edge), (Some(1), Some(0.02)));
    assert_eq!(c.flat_tolerance_qty, Some(1.));
    assert_eq!(c.max_inflight_per_side, 3);
}

#[test]
fn adjusted_maker_is_opt_in_and_the_gate_is_independent() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs");
    let legacy = RuntimeConfig::load_readonly(dir.join("predict-maker-v2-obi.json")).unwrap();
    assert!(legacy.pricing_adjustments.disabled());
    let f = RuntimeConfig::load_readonly(dir.join("predict-maker-v2-f.json")).unwrap();
    assert!(!f.execution_available() && !f.order_submission_enabled);
    assert_eq!(legacy.strategy, f.strategy);
    assert_eq!(legacy.pricing_artifact, f.pricing_artifact);
    let a = &f.pricing_adjustments;
    assert!(a.bias() && a.spot().unwrap().depth_half_life_ms == 20);
    assert_eq!(
        a.width().unwrap().reference,
        dir.canonicalize()
            .unwrap()
            .join("width-reference-20261122.json")
    );
    let mut raw: Value =
        serde_json::from_str(include_str!("../../../configs/predict.json")).unwrap();
    raw["pricingAdjustments"] = json!({"dynamicWidth":{"enabled":false,"reference":"missing"},"marketBias":{"enabled":false},"spotObi":{"enabled":false}});
    let off: RuntimeConfig = serde_json::from_value(raw.clone()).unwrap();
    assert!(off.pricing_adjustments.disabled());
    assert!(
        serde_json::to_value(off)
            .unwrap()
            .get("pricingAdjustments")
            .is_none()
    );
    raw["pricingAdjustments"] = json!({"marketBias":{"enabled":true,"bad":1}});
    assert!(serde_json::from_value::<RuntimeConfig>(raw.clone()).is_err());
    raw["pricingAdjustments"] = json!({"spotObi":{"enabled":true,"coefficient":1.1}});
    assert!(
        serde_json::from_value::<RuntimeConfig>(raw)
            .unwrap()
            .validate_venue(false)
            .is_err()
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
