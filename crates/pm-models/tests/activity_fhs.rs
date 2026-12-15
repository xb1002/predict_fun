use pm_contracts::{MarketSnapshot, Pricer};
use pm_models::{
    NS_PER_SECOND,
    activity_fhs::{ActivityFhsArtifact, ActivityFhsManifest, FhsCalibration},
    engine::{PricingArtifact, PricingEngine},
    rv::{ActivityContext, FastRvRuntime, RvArtifactMetadata, RvCacheSnapshot},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

fn snapshot(h: f64) -> MarketSnapshot {
    serde_json::from_value(json!({
    "timestamp_ns":2*NS_PER_SECOND,"symbol":"btc","market_id":"v2",
    "yes_instrument_id":"yes","no_instrument_id":"no",
    "expiry_ns":2*NS_PER_SECOND+(h*1e9).round() as i64,
    "spot":100.,"strike":100.,"yes_bid":0.49,"yes_ask":0.51,"no_bid":0.49,"no_ask":0.51}))
    .unwrap()
}
fn engine(a: ActivityFhsArtifact, rv: f64) -> PricingEngine {
    let metadata = RvArtifactMetadata {
        symbol: "btc".into(),
        trained_until_ns: 0,
        model_version: "independent-v1".into(),
        horizons: vec![30, 60, 300],
        required_history_rows: 3601,
        rv_floor: None,
    };
    let mut runtime = FastRvRuntime::prediction_cache(metadata.clone(), 3 * NS_PER_SECOND).unwrap();
    runtime
        .apply_cache(RvCacheSnapshot {
            metadata,
            latest_bar_ns: Some(NS_PER_SECOND),
            history_rows: 3601,
            missing_seconds: 0,
            prediction_timestamp_ns: Some(NS_PER_SECOND),
            values: BTreeMap::from([(30, rv), (60, rv), (300, rv)]),
            raw_values: BTreeMap::from([(30, rv), (60, rv), (300, rv)]),
            profile: Default::default(),
            activity: Some(ActivityContext {
                changes_60: 30,
                source_time_ns: 2 * NS_PER_SECOND,
                frame_revision: 1,
            }),
        })
        .unwrap();
    let e = PricingEngine::new(runtime, PricingArtifact::Activity(Box::new(a)));

    e
}

#[test]
fn manifest_rejects_incompatible_windows_calibration_and_formats() {
    let raw: Value =
        serde_json::from_str(include_str!("fixtures/predict_v2/fhs_manifest.json")).unwrap();
    serde_json::from_value::<ActivityFhsManifest>(raw.clone())
        .unwrap()
        .validate()
        .unwrap();
    for (field, value) in [
        ("schema_version", json!(2)),
        ("settlement", json!("invalid")),
        ("activity_window", json!(59)),
        ("median_removed", json!(true)),
        ("variance_unit", json!("annualized")),
    ] {
        let mut bad = raw.clone();
        bad[field] = value;
        assert!(
            serde_json::from_value::<ActivityFhsManifest>(bad)
                .unwrap()
                .validate()
                .is_err()
        );
    }
    for (field, value) in [
        ("widths", json!([1.])),
        ("max_label_ns", json!(1795305600000000000_i64)),
        ("source_model_cut_ns", json!(1795305600000000001_i64)),
    ] {
        let mut bad = raw.clone();
        bad["calibration"][field] = value;
        assert!(
            serde_json::from_value::<ActivityFhsManifest>(bad)
                .unwrap()
                .validate()
                .is_err()
        );
    }
}

#[test]
#[ignore = "需要 PM_ACTIVITY_FHS_ARTIFACT 冻结工件"]
fn full_frozen_shape_matches_360_research_scalars() {
    let source = std::env::var("PM_ACTIVITY_FHS_ARTIFACT").unwrap();
    let mut a = ActivityFhsArtifact::load(&source).unwrap();
    let reference: Value =
        serde_json::from_str(include_str!("fixtures/predict_v2/fhs_reference.json")).unwrap();
    for case in reference["cases"].as_array().unwrap() {
        let spot = case["spot"].as_f64().unwrap();
        let strike = case["strike"].as_f64().unwrap();
        let h = case["horizon"].as_f64().unwrap();
        let rv = case["rv"].as_f64().unwrap();
        let changes = case["changes"].as_u64().unwrap() as u32;
        for (mode, key) in [
            (FhsCalibration::Weekly, "report_weekly"),
            (FhsCalibration::Off, "report_off"),
        ] {
            a.calibration = mode;
            let p = a.price(spot, strike, h, rv, changes).unwrap();

            assert_eq!(p.activity_group, case["group"].as_u64().unwrap() as usize);
            assert_eq!(p.bucket_end, case["bucket_end"].as_u64().unwrap() as usize);
            assert!((p.q - case["q"].as_f64().unwrap()).abs() <= 1e-15);
            assert!((p.p0 - case["p0"].as_f64().unwrap()).abs() <= 1e-15);
            assert_eq!(
                p.k,
                if mode == FhsCalibration::Weekly {
                    case["k"].as_f64().unwrap()
                } else {
                    1.
                }
            );
            // 研究参考值将相等记为全额，Predict 平分这部分概率。
            let expected = if spot == strike {
                if h * rv <= 1e-12 { 0.5 } else { p.p0 * 0.5 }
            } else {
                0.
            };
            assert!((case[key].as_f64().unwrap() - p.up_probability - expected).abs() <= 1e-12);
        }
    }
    a.calibration = FhsCalibration::Weekly;
    let p = a.price(100., 100., 8., 8e-9, 30).unwrap();
    assert!((p.q - (1. - p.p0)).abs() > 1e-6);
    let mut e = engine(a, 8e-9);
    let original = snapshot(8.);
    assert!(e.price(&original).unwrap().up_probability.is_finite());
    let mut cache = e.rv_runtime.cache_snapshot();
    cache.activity.as_mut().unwrap().source_time_ns += 1;
    assert!(e.rv_runtime.apply_cache(cache).is_err());
    let mut cache = e.rv_runtime.cache_snapshot();
    cache.activity = None;
    e.rv_runtime.apply_cache(cache).unwrap();
    assert!(!e.can_price_snapshot(&original));
    assert!(e.price(&original).is_err());
    let dir = tempfile::tempdir().unwrap();
    for name in ["manifest.json", "shape.npz"] {
        std::fs::copy(Path::new(&source).join(name), dir.path().join(name)).unwrap();
    }
    ActivityFhsArtifact::load(dir.path()).unwrap();
    std::fs::write(dir.path().join("shape.npz"), "corrupt").unwrap();
    assert!(ActivityFhsArtifact::load(dir.path()).is_err());
}
