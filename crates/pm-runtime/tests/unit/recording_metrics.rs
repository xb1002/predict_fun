use super::*;
use crate::recording::metrics::MarketFinalInterval;
use crate::recording::{Queues, Record, Recorder};
use pm_nautilus::metrics::Metrics;
use serde_json::json;
use std::sync::{Arc, Condvar, Mutex};

fn row(metrics: &Metrics, cumulative: bool, interval: bool, kind: &'static str) -> MetricsRecord {
    let fixtures: Value = serde_json::from_str(include_str!(
        "../../../pm-contracts/tests/fixtures/python_contracts.json"
    ))
    .unwrap();
    let snapshot = || {
        if cumulative {
            metrics.cumulative()
        } else {
            metrics.window()
        }
    };
    MetricsRecord {
        schema_version: 2,
        kind,
        run_id: "run".into(),
        timestamp_ns: 20,
        window_start_ns: 10,
        runtime: cumulative.then(snapshot),
        interval: interval.then(|| MetricsIntervalRecord {
            start_ns: 10,
            end_ns: 20,
            runtime: metrics.window(),
            inputs: Default::default(),
            bridge: metrics.window(),
            markets: vec![PeriodMarketMetricsRecord {
                market_id: "market".into(),
                metrics: metrics.window(),
            }],
        }),
        bridge_metrics: cumulative.then(snapshot),
        bridge_health: json!({"depth":2,"failed":false}),
        input_health: json!({"binance_spot_bbo":{"received":7}}),
        transport: Value::Null,
        rv_worker: None,
        model: serde_json::from_value(json!({"history_rows":10,"required_history_rows":10,
            "unrepaired_missing_seconds":0,"latest_bar_ns":10,"prediction_timestamp_ns":10,
            "prediction_age_ns":10,"history_ready":true,"prediction_ready":true,
            "model_version":"test","values":{"300":0.01},"raw_values":{"300":0.01}}))
        .unwrap(),
        recorder: None,
        markets: vec![MarketMetricsRecord {
            market_id: "market".into(),
            metrics: cumulative.then(snapshot),
            execution: serde_json::from_value(fixtures["ExecutionSnapshot"].clone()).unwrap(),
            opening_allowed: false,
            execution_ready: true,
            unavailable_since_ns: None,
            last_valid_decision_ns: Some(15),
            reason: Some("spread_too_wide"),
        }],
        audit_sequence: None,
    }
}

fn legacy_json(row: &MetricsRecord) -> Value {
    let markets: Vec<_> = row
        .markets
        .iter()
        .map(|market| {
            let metrics = market.metrics.as_ref().unwrap_or_else(|| &row.interval.as_ref().unwrap().markets[0].metrics);
            json!({"market_id":market.market_id,"metrics":metrics,
                "execution":market.execution,"opening_allowed":market.opening_allowed,
                "execution_ready":market.execution_ready,"unavailable_since_ns":market.unavailable_since_ns,
                "last_valid_decision_ns":market.last_valid_decision_ns,"reason":market.reason})
        })
        .collect();
    let interval = row.interval.as_ref().map(|period| {
        json!({"start_ns":period.start_ns,"end_ns":period.end_ns,
            "runtime":period.runtime,"bridge":period.bridge,
            "markets":period.markets.iter().map(|market|
                json!({"market_id":market.market_id,"metrics":market.metrics})).collect::<Vec<_>>()})
    });
    json!({"schema_version":1,"kind":row.kind,"run_id":row.run_id,
        "timestamp_ns":row.timestamp_ns,"window_start_ns":row.window_start_ns,
        "runtime":row.runtime.as_ref().unwrap_or_else(|| &row.interval.as_ref().unwrap().runtime),"interval":interval,
        "bridge_metrics":row.bridge_metrics.as_ref().unwrap_or_else(|| &row.interval.as_ref().unwrap().bridge),
        "bridge_health":row.bridge_health,"input_health":row.input_health,
        "transport":row.transport,"rv_worker":row.rv_worker,"model":row.model,"recorder":row.recorder,"markets":markets})
}

#[test]
fn deferred_metrics_preserve_window_cumulative_final_schema_and_frozen_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metrics.jsonl");
    let mut recorder = Recorder::start(&path).unwrap();
    let mut metrics = Metrics::default();
    metrics.add("decisions", 2);
    for duration in [0, 1, 33, 3_000_001] {
        metrics.observe("input_to_decision", duration);
    }
    metrics.reset_window();
    metrics.add("decisions", 3);
    metrics.observe("input_to_decision", 1234);
    let mut expected = std::collections::BTreeMap::new();
    for (cumulative, interval, critical, kind) in [
        (false, true, false, "metrics_window"),
        (true, false, false, "metrics_cumulative"),
        (true, true, true, "metrics_final"),
    ] {
        let record = row(&metrics, cumulative, interval, kind);
        let mut value = legacy_json(&record);
        value["schema_version"] = 2.into();
        if !cumulative {
            let object = value.as_object_mut().unwrap();
            object.remove("runtime");
            object.remove("bridge_metrics");
            for market in object["markets"].as_array_mut().unwrap() {
                market.as_object_mut().unwrap().remove("metrics");
            }
        }
        if kind != "metrics_final" {
            let object = value.as_object_mut().unwrap();
            object.remove("runtime");
            object.remove("bridge_metrics");
            object.insert("markets".into(), json!([]));
        }
        if critical {
            value["audit_sequence"] = 1.into();
        }
        expected.insert(kind.to_owned(), value);
        recorder.record_metrics(record, critical).unwrap();
    }
    // 记录持有窗口快照；之后的 reset 和新样本不能改写已入队的统计。
    metrics.reset_window();
    metrics.add("decisions", 100);
    metrics.observe("input_to_decision", u64::MAX);
    recorder.close().unwrap();
    let actual: std::collections::BTreeMap<String, Value> = std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| {
            let value: Value = serde_json::from_str(line).unwrap();
            (value["kind"].as_str().unwrap().to_owned(), value)
        })
        .collect();
    assert_eq!(actual, expected);
    assert_eq!(
        actual["metrics_window"]["interval"]["runtime"]["counters"]["decisions"],
        3
    );
    assert_eq!(
        actual["metrics_final"]["runtime"]["counters"]["decisions"],
        5
    );
    assert_eq!(
        actual["metrics_final"]["interval"]["runtime"]["counters"]["decisions"],
        3
    );
    assert_eq!(recorder.health().critical_persisted_sequence, 1);
    assert!(actual["metrics_window"].get("runtime").is_none());
    assert_eq!(actual["metrics_window"]["markets"], json!([]));
    assert!(actual["metrics_cumulative"].get("runtime").is_none());
    assert_eq!(actual["metrics_cumulative"]["markets"], json!([]));
}

#[test]
fn periodic_metrics_size_is_independent_of_retained_market_history() {
    let mut metrics = Metrics::default();
    metrics.add("decisions", 7);
    for duration in [10, 20, 30, 100] {
        metrics.observe("input_to_decision", duration);
    }
    let mut periodic = row(&metrics, true, true, "metrics_cumulative");
    let before = pm_live_evaluation::health::evaluate_rows(
        vec![serde_json::to_value(&periodic).unwrap()],
        &Default::default(),
        20,
    )
    .unwrap();
    for index in 0..500 {
        periodic.markets.push(MarketMetricsRecord {
            market_id: format!("historical-{index}"),
            metrics: Some(metrics.cumulative()),
            execution: periodic.markets[0].execution.clone(),
            opening_allowed: false,
            execution_ready: false,
            unavailable_since_ns: None,
            last_valid_decision_ns: None,
            reason: None,
        });
    }
    let original_bytes = serde_json::to_vec(&periodic).unwrap().len();
    periodic.compact_periodic();
    let compact = serde_json::to_value(&periodic).unwrap();
    let after =
        pm_live_evaluation::health::evaluate_rows(vec![compact.clone()], &Default::default(), 20)
            .unwrap();
    assert_eq!(
        serde_json::to_value(before).unwrap(),
        serde_json::to_value(after).unwrap()
    );
    assert!(serde_json::to_vec(&compact).unwrap().len() * 20 < original_bytes);
    assert_eq!(compact["interval"]["runtime"]["counters"]["decisions"], 7);
    assert!(!compact["interval"]["runtime"]["durations"]["input_to_decision"]["distribution"]["buckets"].as_array().unwrap().is_empty());
    let mut final_row = row(&metrics, true, true, "metrics_final");
    let final_before = serde_json::to_value(&final_row).unwrap();
    final_row.compact_periodic();
    assert_eq!(serde_json::to_value(final_row).unwrap(), final_before);
}

#[test]
fn window_statistics_are_smaller_without_changing_interval_histograms_or_market_health() {
    let mut metrics = Metrics::default();
    for i in 0..100 {
        metrics.observe("input_to_decision", i * 100_000);
    }
    let record = row(&metrics, false, true, "metrics_window");
    let old = legacy_json(&record);
    let compact = serde_json::to_value(&record).unwrap();
    assert_eq!(compact["interval"], old["interval"]);
    for key in [
        "market_id",
        "execution",
        "opening_allowed",
        "execution_ready",
        "reason",
    ] {
        assert_eq!(compact["markets"][0][key], old["markets"][0][key]);
    }
    let before = serde_json::to_vec(&old).unwrap().len();
    let after = serde_json::to_vec(&compact).unwrap().len();
    assert!(after * 100 < before * 70, "before={before} after={after}");
    let active = PeriodMarketMetricsRecord {
        market_id: "old".into(),
        metrics: metrics.window(),
    };
    assert!(active.has_activity());
    metrics.reset_window();
    let idle = PeriodMarketMetricsRecord {
        market_id: "old".into(),
        metrics: metrics.window(),
    };
    assert!(!idle.has_activity());
    metrics.increment("late_fill");
    assert!(
        PeriodMarketMetricsRecord {
            market_id: "old".into(),
            metrics: metrics.window()
        }
        .has_activity()
    );
}

#[test]
fn typed_metrics_use_existing_normal_and_critical_queue_limits() {
    let mut recorder = Recorder {
        queues: Arc::new((Mutex::new(Queues::default()), Condvar::new())),
        config: crate::config::StrategyRecordingConfig {
            queue_capacity: 1,
            critical_queue_capacity: 1,
            ..Default::default()
        },
        thread: None,
        evaluation: None,
    };
    let metrics = Metrics::default();
    recorder
        .record_metrics(row(&metrics, false, true, "metrics_window"), false)
        .unwrap();
    recorder
        .record_metrics(row(&metrics, false, true, "metrics_window"), false)
        .unwrap();
    assert_eq!(recorder.dropped(), 1);
    assert!(recorder.audit_healthy());
    recorder
        .record_metrics(row(&metrics, true, true, "metrics_final"), true)
        .unwrap();
    {
        let queues = recorder.queues.0.lock().unwrap();
        assert!(matches!(queues.normal.front(), Some(Record::Metrics(_))));
        assert!(
            matches!(queues.critical.front(), Some(Record::Metrics(value)) if value.audit_sequence == Some(1))
        );
    }
    assert!(
        recorder
            .record_metrics(row(&metrics, true, true, "metrics_final"), true)
            .is_err()
    );
    assert_eq!(recorder.health().critical_failures, 1);
    assert!(!recorder.audit_healthy());
    assert!(recorder.close().is_err());
}

#[test]
fn market_final_keeps_schema_audit_sequence_and_background_logger_drains() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("market-final.jsonl");
    let mut recorder = Recorder::start(&path).unwrap();
    let metrics = Metrics::default();
    let record = row(&metrics, true, true, "metrics_final");
    let final_row = MarketFinalRecord {
        schema_version: 1,
        kind: "market_final",
        run_id: "run".into(),
        market_id: "market".into(),
        timestamp_ns: 20,
        metrics: metrics.cumulative(),
        execution: record.markets[0].execution.clone(),
        interval: MarketFinalInterval {
            start_ns: 10,
            end_ns: 20,
            metrics: metrics.window(),
        },
        audit_sequence: None,
    };
    let expected = json!({"schema_version":1,"kind":"market_final","run_id":"run",
        "market_id":"market","timestamp_ns":20,"metrics":metrics.cumulative(),
        "execution":record.markets[0].execution,"interval":{"start_ns":10,"end_ns":20,"metrics":metrics.window()},
        "audit_sequence":1});
    recorder.record_market_final(final_row).unwrap();
    recorder.close().unwrap();
    let actual: Value =
        serde_json::from_str(std::fs::read_to_string(&path).unwrap().trim()).unwrap();
    assert_eq!(actual, expected);
    let mut logger = MetricsLogger::start(1).unwrap();
    for _ in 0..10 {
        assert!(logger.record(
            Record::Metrics(Box::new(row(&metrics, true, true, "metrics_final"))),
            true
        ));
    }
    assert_eq!(logger.close().unwrap(), 10);
    assert_eq!(logger.close().unwrap(), 0);
}
