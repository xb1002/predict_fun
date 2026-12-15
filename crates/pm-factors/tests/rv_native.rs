mod common;
use common::*;
use pm_factors::{profiles::rv_profile, *};
use pm_models::{
    data::Bar,
    features::build_rv_features,
    lightgbm::LightGbm,
    rv::{FastRvRuntime, RvArtifact, RvInputTime},
};
use std::{collections::BTreeMap, path::PathBuf};

#[test]
#[ignore = "需要真实 PM_LIGHTGBM_LIBRARY 与 PM_RV_ARTIFACT"]
fn real_rv_legacy_bars_and_migrated_factor_rows_match_predictions_and_interpolation() {
    let api = LightGbm::from_env().unwrap();
    let path = PathBuf::from(std::env::var("PM_RV_ARTIFACT").unwrap());
    let artifact = RvArtifact::load(&path, &api).unwrap();
    let source: serde_json::Value = serde_json::from_str(include_str!(
        "../../pm-models/tests/fixtures/synthetic_inputs.json"
    ))
    .unwrap();
    let data: Vec<Bar> = serde_json::from_value(source["bars"].clone()).unwrap();
    let mut defs = Vec::new();
    for model in &artifact.models {
        defs.extend(
            rv_profile(
                &key(InputKind::Bar),
                model.horizon_seconds,
                model.jump_threshold,
            )
            .unwrap()
            .into_iter()
            .filter(|d| {
                model
                    .feature_names
                    .iter()
                    .any(|n| d.id == format!("rv.h{}.{}", model.horizon_seconds, n))
            }),
        );
    }
    let p = plan(defs.clone())
        .with_read_groups(vec![FactorReadGroup {
            id: "rv".into(),
            members: defs,
            boundary: FrameBoundary::Bar,
            pending_capacity: 2,
        }])
        .unwrap();
    let factors = builtin::implementations(&p).unwrap();
    let mut e = engine::FactorEngine::new(p, factors, 10000, "rv-native".into()).unwrap();
    let rows: Vec<_> = data
        .iter()
        .enumerate()
        .map(|(i, b)| {
            let mut r = bar(b.timestamp_ns / 1_000_000_000, i as u64 + 1, b.open);
            if let pm_contracts::CanonicalEvent::Bar(v) = &mut r.event {
                v.volume = b.volume;
            }
            r
        })
        .collect();
    e.ingest(&FactorInput::Append(rows)).unwrap();
    for _ in 0..1000 {
        if !e.pending() {
            break;
        }
        e.advance(data.last().unwrap().timestamp_ns + 1_000_000_000, 65536);
    }
    assert!(!e.pending());
    let frame = e.cache().read_frame("rv").frame.unwrap();
    assert!(
        frame
            .members
            .iter()
            .all(|r| r.status == FactorStatus::Ready)
    );
    let times = RvInputTime::from_frame(frame.as_of, frame.as_of + 123).unwrap();
    assert_eq!(times.prediction_origin, data.last().unwrap().timestamp_ns);
    let values: BTreeMap<_, _> = frame
        .members
        .iter()
        .map(|r| (r.factor_id.clone(), r.value.unwrap()))
        .collect();
    // 逐期限切换需求，结果必须与完整计算逐值相同，且其他期限不增加计算次数。
    for model in &artifact.models {
        let ids: Vec<_> = model
            .feature_names
            .iter()
            .map(|n| format!("rv.h{}.{}", model.horizon_seconds, n))
            .collect();
        let before: BTreeMap<_, _> = e
            .metrics()
            .into_iter()
            .map(|(id, m)| (id.to_owned(), m.calculations))
            .collect();
        e.cache().request_members("rv", "native", &ids).unwrap();
        e.advance(frame.as_of, 65536);
        assert!(!e.pending());
        let selected = e.cache().read_frame("rv").frame.unwrap();
        assert_eq!(selected.members.len(), ids.len());
        for result in &selected.members {
            assert_eq!(result.as_of, Some(frame.as_of));
            assert_eq!(result.value, Some(values[&result.factor_id]));
        }
        for (id, m) in e.metrics() {
            if !ids.iter().any(|v| v == id) {
                assert_eq!(m.calculations, before[id]);
            }
        }
    }
    let mut rows = BTreeMap::new();
    let mut max_feature = 0.0_f64;
    for model in &artifact.models {
        let reference =
            build_rv_features(&data, model.horizon_seconds, model.jump_threshold).unwrap();
        let row: Vec<_> = model
            .feature_names
            .iter()
            .map(|n| {
                let v = values[&format!("rv.h{}.{}", model.horizon_seconds, n)];
                max_feature = max_feature.max((v - reference[n]).abs());
                v
            })
            .collect();
        rows.insert(model.horizon_seconds, row);
    }
    let mut legacy =
        FastRvRuntime::new(RvArtifact::load(&path, &api).unwrap(), 5_000_000_000).unwrap();
    for b in &data {
        legacy.update_bar(*b).unwrap();
    }
    let mut max_relative = 0.0_f64;
    for h in [30.0, 45.0, 60.0, 75.0, 120.0, 285.0, 300.0] {
        legacy.update_prediction(h).unwrap();
        let old = legacy.predict(times.prediction_origin, h).unwrap();
        let new = artifact
            .predict_rows(&rows, h, times.prediction_origin)
            .unwrap();
        for (a, b) in [
            (old.raw_rv_mean, new.raw_rv_mean),
            (old.rv_mean, new.rv_mean),
        ] {
            let relative = (a - b).abs() / a.abs().max(1e-30);
            max_relative = max_relative.max(relative);
            assert!(
                (a - b).abs() <= 1e-20 + 1e-8 * a.abs(),
                "h={h} old={a:e} new={b:e} relative={relative:e}"
            );
        }
    }
    // 原生树阈值附近共享入口与直接原生调用遵守同一还原、floor。
    let model = &artifact.models[0];
    let text = model.model.to_model_string().unwrap();
    let feature: usize = text
        .lines()
        .find_map(|l| l.strip_prefix("split_feature="))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let threshold: f64 = text
        .lines()
        .find_map(|l| l.strip_prefix("threshold="))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    for x in [threshold.next_down(), threshold, threshold.next_up()] {
        let mut row = rows[&model.horizon_seconds].clone();
        row[feature] = x;
        let (raw, floored) = model.predict_row(&row, artifact.metadata.rv_floor).unwrap();
        let (without_floor, _) = model.predict_row(&row, None).unwrap();
        assert_eq!(raw, without_floor);
        assert_eq!(
            floored,
            artifact.metadata.rv_floor.map_or(raw, |f| f.max(raw))
        );
        assert_eq!(
            model.predict_row(&row, Some(raw * 2.0)).unwrap().1,
            raw * 2.0
        );
    }
    println!(
        "real RV {} horizons={} max_feature_abs={max_feature:e} max_final_relative={max_relative:e}",
        artifact.metadata.model_version,
        artifact.models.len()
    );
}
