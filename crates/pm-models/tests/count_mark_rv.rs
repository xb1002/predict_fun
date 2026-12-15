use pm_models::{
    count_mark_rv::{CountMarkManifest, CountMarkRvArtifact},
    lightgbm::LightGbm,
};
use serde_json::Value;
use std::{collections::BTreeMap, path::Path};

fn reference() -> Value {
    serde_json::from_str(include_str!("fixtures/predict_v2/rv_reference.json")).unwrap()
}
fn near(actual: f64, expected: f64, absolute: f64, relative: f64) {
    assert!(
        (actual - expected).abs() <= absolute + relative * expected.abs(),
        "{actual:.18e} vs {expected:.18e}"
    );
}
fn row(case: &Value, index: usize) -> Vec<f64> {
    case["count_rows"][index]
        .as_array()
        .unwrap()
        .iter()
        .chain(case["mark_row"].as_array().unwrap())
        .map(|v| v.as_f64().unwrap())
        .collect()
}

#[test]
fn count_mark_manifest_rejects_unknown_and_incompatible_contracts() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/predict_v2/rv_manifest.json")).unwrap();
    let valid: CountMarkManifest = serde_json::from_value(fixture.clone()).unwrap();
    valid.validate().unwrap();
    for (field, value) in [
        ("schema_version", serde_json::json!(2)),
        ("artifact_type", serde_json::json!("old")),
        ("variance_unit", serde_json::json!("annualized")),
        ("feature_precision", serde_json::json!("float64")),
    ] {
        let mut invalid = fixture.clone();
        invalid[field] = value;
        assert!(
            serde_json::from_value::<CountMarkManifest>(invalid)
                .unwrap()
                .validate()
                .is_err()
        );
    }
    let mut invalid = fixture.clone();
    invalid["metadata"]["rv_floor"] = serde_json::json!(1e-9);
    assert!(
        serde_json::from_value::<CountMarkManifest>(invalid)
            .unwrap()
            .validate()
            .is_err()
    );
    let mut invalid = fixture.clone();
    invalid["models"][0]["count"]["file"] = serde_json::json!("../elsewhere.txt");
    assert!(
        serde_json::from_value::<CountMarkManifest>(invalid)
            .unwrap()
            .validate()
            .is_err()
    );
    let mut invalid = fixture;
    invalid["unknown"] = serde_json::json!(true);
    assert!(serde_json::from_value::<CountMarkManifest>(invalid).is_err());
}

#[test]
#[ignore = "需要真实 PM_LIGHTGBM_LIBRARY 和 PM_COUNT_MARK_RV_ARTIFACT 工件"]
fn twelve_real_models_match_frozen_references_after_relocation() {
    let source = std::env::var("PM_COUNT_MARK_RV_ARTIFACT").unwrap();
    let relocated = tempfile::tempdir().unwrap();
    for file in std::fs::read_dir(&source).unwrap() {
        let file = file.unwrap();
        std::fs::copy(file.path(), relocated.path().join(file.file_name())).unwrap();
    }
    let api = LightGbm::from_env().unwrap();
    let artifact = CountMarkRvArtifact::load(relocated.path(), &api).unwrap();
    assert!(artifact.manifest.metadata.rv_floor.is_none());
    let reference = reference();
    for case in reference["cases"].as_array().unwrap() {
        let mut rows = BTreeMap::new();
        for (index, node) in case["nodes"].as_array().unwrap().iter().enumerate() {
            let input = row(case, index);
            let actual = artifact.predict_heads(index, &input).unwrap();
            near(actual.count, node["count"].as_f64().unwrap(), 1e-12, 1e-10);
            near(actual.mark, node["mark"].as_f64().unwrap(), 1e-12, 1e-10);
            near(
                actual.variance,
                node["variance"].as_f64().unwrap(),
                1e-18,
                1e-8,
            );
            rows.insert(node["horizon"].as_u64().unwrap() as usize, input);
        }
        for h in [0.1, 1., 29., 30., 45., 60., 120., 180., 240., 300.] {
            let actual = artifact
                .predict_rows(&rows, h, case["bar_label_ns"].as_i64().unwrap())
                .unwrap();
            let left = if h == 45. { 30 } else { (h as usize).max(30) };
            let expected = if h == 45. {
                (artifact.predict_heads(0, &rows[&30]).unwrap().variance
                    + artifact.predict_heads(1, &rows[&60]).unwrap().variance)
                    / 2.
            } else {
                artifact
                    .predict_heads(
                        artifact
                            .manifest
                            .metadata
                            .horizons
                            .iter()
                            .position(|v| *v == left)
                            .unwrap(),
                        &rows[&left],
                    )
                    .unwrap()
                    .variance
            };
            near(actual.rv_mean, expected, 1e-18, 1e-8);
            assert_eq!(actual.rv_mean, actual.raw_rv_mean);
        }
        for h in [0., -1., 300.1, f64::NAN] {
            assert!(artifact.predict_rows(&rows, h, 0).is_err());
        }
    }
    for entry in reference["tree_boundaries"].as_array().unwrap() {
        let h = entry["horizon"].as_u64().unwrap() as usize;
        let index = artifact
            .manifest
            .metadata
            .horizons
            .iter()
            .position(|v| *v == h)
            .unwrap();
        let mut input = row(&reference["cases"][0], index);
        let offset = if entry["head"] == "count" { 0 } else { 56 };
        for (i, value) in entry["row"].as_array().unwrap().iter().enumerate() {
            input[offset + i] = value.as_f64().unwrap();
        }
        let actual = artifact.predict_heads(index, &input).unwrap();
        near(
            if offset == 0 {
                actual.count
            } else {
                actual.mark
            },
            entry["prediction"].as_f64().unwrap(),
            1e-12,
            1e-10,
        );
    }
    let broken = relocated.path().join("count_30.txt");
    std::fs::write(&broken, "corrupt").unwrap();
    assert!(CountMarkRvArtifact::load(relocated.path(), &api).is_err());
    std::fs::remove_file(broken).unwrap();
    assert!(CountMarkRvArtifact::load(relocated.path(), &api).is_err());
    assert!(Path::new(&source).join("count_30.txt").exists());
}
