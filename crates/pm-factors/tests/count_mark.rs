mod common;
use ndarray::{Array1, Array2};
use ndarray_npy::NpzReader;
use pm_contracts::{BarEvent, CanonicalEvent, EventKind};
use pm_factors::{
    count_mark::{self, COUNT_FEATURES, MARK_FEATURES, NODES},
    profiles::*,
    *,
};
use serde_json::Value;

#[test]
fn frozen_research_features_match_every_float32_column() {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../pm-models/tests/fixtures/predict_v2");
    let reference: Value =
        serde_json::from_slice(&std::fs::read(directory.join("rv_reference.json")).unwrap())
            .unwrap();
    let mut reader =
        NpzReader::new(std::fs::File::open(directory.join("raw_windows.npz")).unwrap()).unwrap();
    let mut errors = Vec::new();
    let mut engine = None;
    for (i, case) in reference["cases"].as_array().unwrap().iter().enumerate() {
        let ts: Array1<i64> = reader.by_name(&format!("timestamps_{i}")).unwrap();
        let values: Array2<f64> = reader.by_name(&format!("bars_{i}")).unwrap();
        let bars: Vec<BarEvent> = ts
            .iter()
            .zip(values.rows())
            .enumerate()
            .map(|(j, (t, row))| BarEvent {
                envelope: common::env(EventKind::Bar, *t, j as u64, "binance"),
                instrument_id: "BTCUSDT.BINANCE".into(),
                open_price: row[0],
                volume: row[1],
                close_price: Some(row[2]),
                range_sq: Some(row[3]),
                trades: Some(row[4] as u64),
                taker_buy_volume: Some(row[5]),
                high_price: None,
                low_price: None,
            })
            .collect();
        let refs: Vec<_> = bars.iter().collect();
        let feature =
            count_mark::compute(&refs, reference["jump_threshold"].as_f64().unwrap()).unwrap();
        if i == 0 {
            let mut synthetic = bars.clone();
            for b in &mut synthetic {
                b.open_price = 100.;
            }
            synthetic[3600].open_price = 200.;
            let exact = 200_f64.ln() - 100_f64.ln();
            let refs: Vec<_> = synthetic.iter().collect();
            let at = count_mark::compute(&refs, exact).unwrap();
            let below = count_mark::compute(&refs, exact - 1e-12).unwrap();
            let col = MARK_FEATURES
                .iter()
                .position(|n| *n == "jump_count_60")
                .unwrap();
            assert_eq!(at.mark[col], 0.);
            assert_eq!(below.mark[col], 1.);
        }
        if i == 0 || i == 6 {
            let mut records: Vec<_> = bars
                .iter()
                .enumerate()
                .map(|(j, b)| {
                    let mut record = common::bar(
                        b.envelope.ts_event_ns / 1_000_000_000,
                        j as u64 + 1,
                        b.open_price,
                    );
                    record.event = CanonicalEvent::Bar(b.clone());
                    record
                })
                .collect();
            let e = engine.get_or_insert_with(|| {
                common::engine(
                    count_mark_profile(
                        &common::key(InputKind::Bar),
                        30,
                        reference["jump_threshold"].as_f64().unwrap(),
                    )
                    .unwrap(),
                )
            });
            if i == 0 {
                e.ingest(&FactorInput::Append(records)).unwrap();
            } else {
                let record = records.pop().unwrap();
                e.ingest(&FactorInput::ReplaceRange {
                    key: record.key.clone(),
                    from_ns: record.source_time_ns,
                    records: vec![record],
                    epoch: 1,
                })
                .unwrap();
            }
            while e.pending() {
                e.advance(case["decision_ns"].as_i64().unwrap(), 1000);
            }
            for (j, name) in COUNT_FEATURES.iter().enumerate() {
                assert_eq!(
                    e.cache()
                        .get_latest(&format!("rv.h30.count.{name}"))
                        .unwrap()
                        .value,
                    Some(f64::from(feature.count[j]))
                );
            }
            for (j, name) in MARK_FEATURES.iter().enumerate() {
                assert_eq!(
                    e.cache()
                        .get_latest(&format!("rv.h30.mark.{name}"))
                        .unwrap()
                        .value,
                    Some(f64::from(feature.mark[j]))
                );
            }
        }
        for (j, h) in NODES.iter().enumerate() {
            let mut count = feature.count;
            count[0] = *h as f32;
            count[1] = feature.rates[j];
            for (col, name) in COUNT_FEATURES.iter().enumerate() {
                let expected = case["count_rows"][j][col].as_f64().unwrap() as f32;
                if count[col].to_bits() != expected.to_bits() {
                    errors.push(format!(
                        "case={i} count{h} {name}: {} vs {expected}",
                        count[col]
                    ));
                }
            }
        }
        for (col, name) in MARK_FEATURES.iter().enumerate() {
            let expected = case["mark_row"][col].as_f64().unwrap() as f32;
            if feature.mark[col].to_bits() != expected.to_bits() {
                errors.push(format!(
                    "case={i} mark {name}: {} vs {expected}",
                    feature.mark[col]
                ));
            }
        }
        assert!(
            count_mark::compute(&refs[..3600], reference["jump_threshold"].as_f64().unwrap())
                .is_err()
        );
        let mut incomplete = bars[3600].clone();
        incomplete.trades = None;
        let mut missing = refs.clone();
        missing[3600] = &incomplete;
        assert!(
            count_mark::compute(&missing, reference["jump_threshold"].as_f64().unwrap()).is_err()
        );
        let mut gapped = bars[3600].clone();
        gapped.envelope.ts_event_ns += 1_000_000_000;
        missing[3600] = &gapped;
        assert!(
            count_mark::compute(&missing, reference["jump_threshold"].as_f64().unwrap()).is_err()
        );
    }
    assert!(
        errors.is_empty(),
        "{} mismatches:\n{}",
        errors.len(),
        errors.join("\n")
    );
}

#[test]
fn activity_is_available_with_only_v1_rv_and_tracks_the_same_closed_frame() {
    let key = common::key(InputKind::Bar);
    let mut defs = rv_profile(&key, 60, 0.001).unwrap();
    defs.push(activity_profile(&key).unwrap());
    let mut e = common::engine(defs);
    let mut records: Vec<_> = (1..=3601)
        .map(|i| common::bar(i, i as u64, 100. + (i % 3) as f64))
        .collect();
    e.ingest(&FactorInput::Append(records.clone())).unwrap();
    while e.pending() {
        e.advance(3602_000_000_000, 1000);
    }
    let before = e.cache().get_latest("activity.open_changes_60").unwrap();
    assert_eq!(before.value, Some(60.));
    let last = records.last_mut().unwrap();
    let CanonicalEvent::Bar(b) = &mut last.event else {
        panic!()
    };
    b.open_price = 100. + (3600 % 3) as f64;
    e.ingest(&FactorInput::ReplaceRange {
        key,
        from_ns: last.source_time_ns,
        records: vec![last.clone()],
        epoch: 1,
    })
    .unwrap();
    while e.pending() {
        e.advance(3602_000_000_000, 1000);
    }
    let after = e.cache().get_latest("activity.open_changes_60").unwrap();
    assert_eq!(after.value, Some(59.));
    assert!(after.revision > before.revision);
    assert!(
        e.cache()
            .get_latest("rv.h60.rv_60")
            .unwrap()
            .value
            .is_some()
    );
}
