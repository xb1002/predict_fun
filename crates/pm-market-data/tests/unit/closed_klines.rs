use super::*;
use crate::ingestion::PartitionKey;
use serde_json::json;

fn bar(open: i64, price: f64, rest: bool) -> NormalizedEvent {
    if rest {
        binance::backfill_event(
            "btcusdt",
            &json!([open, price, price, price, price, "1", open + 999]),
            time::now_ns(),
        )
        .unwrap()
    } else {
        binance::parse(
            &json!({"stream":"btcusdt@kline_1s","data":{"k":{
        "t":open,"o":price,"h":price,"l":price,"c":price,"v":"1","x":true}}})
            .to_string(),
            "track_1",
            time::now_ns(),
        )
        .unwrap()
        .remove(0)
    }
}
fn setup(last: i64) -> (ClosedKlines, Ingestion, Lease, LiveDataFeed) {
    let ingestion = Ingestion::default();
    let lease = ingestion.register(PartitionKey::kline("btcusdt", "1s"));
    (
        ClosedKlines::new(HashMap::from([("btcusdt".into(), last)])),
        ingestion,
        lease,
        LiveDataFeed::new(32, None).unwrap(),
    )
}
#[test]
fn factors_observe_bar_gap_and_typed_contiguous_recovery() {
    use pm_contracts::factors::*;
    let start = time::now_ns() / 1_000_000 / 1000 * 1000 - 10000;
    let (worker, ingestion, lease, feed) = setup(start);
    let key = InputKey {
        source: "binance".into(),
        instrument: "BTCUSDT.BINANCE".into(),
        kind: InputKind::Bar,
        period_ns: Some(1_000_000_000),
    };
    let factor_feed = crate::factor_feed::FactorFeed::default();
    let mut rx = factor_feed.subscribe(100).unwrap();
    worker.factors.lock().unwrap().bind(
        &crate::factor_sources::FactorSourcePlan::new([key.clone()]).unwrap(),
        factor_feed,
    );
    worker
        .accept(
            bar(start + 1000, 10.0, false),
            &ingestion,
            &lease,
            &feed,
            "track_1",
        )
        .unwrap();
    let ready = worker.symbol("btcusdt").state.lock().unwrap().drain();
    worker.factors.lock().unwrap().deliver(&ready).unwrap();
    assert!(matches!(
        rx.try_next().unwrap().as_ref(),
        FactorInput::Recovered { .. }
    ));
    let input = rx.try_next().unwrap();
    let FactorInput::Append(rs) = input.as_ref() else {
        panic!()
    };
    assert_eq!(rs[0].source_time_ns, (start + 2000) * 1_000_000);
    worker
        .accept(
            bar(start + 4000, 10.0, false),
            &ingestion,
            &lease,
            &feed,
            "track_1",
        )
        .unwrap();
    assert!(matches!(
        rx.try_next().unwrap().as_ref(),
        FactorInput::ContinuityLost { .. }
    ));
    assert!(
        worker
            .symbol("btcusdt")
            .state
            .lock()
            .unwrap()
            .drain()
            .is_empty()
    );
    for offset in [2, 3] {
        worker
            .accept(
                bar(start + offset * 1000, 10.0, true),
                &ingestion,
                &lease,
                &feed,
                "rest_backfill",
            )
            .unwrap();
    }
    let ready = worker.symbol("btcusdt").state.lock().unwrap().drain();
    worker.factors.lock().unwrap().deliver(&ready).unwrap();
    let revisions: Vec<_> = std::iter::from_fn(|| rx.try_next()).collect();
    let rs = revisions
        .iter()
        .find_map(|r| {
            if let FactorInput::ReplaceRange { records, .. } = r.as_ref() {
                Some(records)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(rs.len(), 3);
    assert!(rs.iter().all(|r| r.key == key));
}
#[test]
fn pending_live_bar_survives_rest_duplicate_and_applies_once_after_the_gap() {
    let start = time::now_ns() / 1_000_000 / 1000 * 1000 - 10000;
    let (worker, ingestion, lease, feed) = setup(start);
    worker
        .accept(
            bar(start + 3000, 10.0, false),
            &ingestion,
            &lease,
            &feed,
            "track_1",
        )
        .unwrap();
    let symbol = worker.symbol("btcusdt");
    assert!(symbol.state.lock().unwrap().drain().is_empty());
    for offset in 1..=3 {
        worker
            .accept(
                bar(start + offset * 1000, 10.0, true),
                &ingestion,
                &lease,
                &feed,
                "rest_backfill",
            )
            .unwrap();
    }
    let mut s = symbol.state.lock().unwrap();
    let ready = s.drain();
    assert_eq!(
        ready
            .iter()
            .map(|r| r.envelope().ts_event_ns / 1_000_000)
            .collect::<Vec<_>>(),
        vec![start + 1000, start + 2000, start + 3000]
    );
    assert_eq!(ready[2].envelope().source, "binance");
    assert!(s.drain().is_empty());
    assert_eq!(ingestion.metrics()[0].1.accepted, 3);
    assert_eq!(ingestion.metrics()[0].1.duplicate, 1);
}
#[test]
fn pending_conflict_requires_rest_and_applied_conflict_is_fatal() {
    let start = time::now_ns() / 1_000_000 / 1000 * 1000 - 10000;
    let (worker, ingestion, lease, feed) = setup(start);
    for price in [10.0, 11.0] {
        worker
            .accept(
                bar(start + 1000, price, false),
                &ingestion,
                &lease,
                &feed,
                "track_1",
            )
            .unwrap();
    }
    let symbol = worker.symbol("btcusdt");
    assert!(symbol.state.lock().unwrap().drain().is_empty());
    assert_eq!(
        symbol.state.lock().unwrap().recovery_page(),
        Some((start + 1000, start + 1000))
    );
    worker
        .accept(
            bar(start + 1000, 11.0, true),
            &ingestion,
            &lease,
            &feed,
            "rest_backfill",
        )
        .unwrap();
    assert_eq!(symbol.state.lock().unwrap().drain().len(), 1);
    worker
        .accept(
            bar(start + 1000, 11.0, false),
            &ingestion,
            &lease,
            &feed,
            "track_2",
        )
        .unwrap();
    assert!(
        worker
            .accept(
                bar(start + 1000, 12.0, false),
                &ingestion,
                &lease,
                &feed,
                "track_1"
            )
            .is_err()
    );
}
#[test]
fn capacity_recovers_from_last_contiguous_with_bounded_pages_beyond_two_hours() {
    let start = time::now_ns() / 1_000_000 / 1000 * 1000 - 20_000_000;
    let (worker, ingestion, lease, feed) = setup(start);
    let symbol = worker.symbol("btcusdt");
    {
        let mut s = symbol.state.lock().unwrap();
        for offset in 2..=KLINE_CAPACITY + 1 {
            s.pending.insert(
                start + offset as i64 * 1000,
                bar(start + offset as i64 * 1000, 10.0, true),
            );
        }
    }
    worker
        .accept(
            bar(start + 15_000_000, 10.0, true),
            &ingestion,
            &lease,
            &feed,
            "rest_backfill",
        )
        .unwrap();
    let s = symbol.state.lock().unwrap();
    assert_eq!(s.last, Some(start));
    assert_eq!(s.pending.len(), 1);
    assert_eq!(
        s.recovery_page(),
        Some((start + 1000, start + PAGE_BARS * 1000))
    );
    assert!(retryable(&crate::Error::Invalid(
        "kline backfill has gaps".into()
    )));
    assert!(!retryable(&crate::Error::Invalid(
        "invalid kline response".into()
    )));
}

#[tokio::test(start_paused = true)]
async fn rest_timeout_keeps_the_contiguous_watermark_and_retries() {
    let start = time::now_ns() / 1_000_000 / 1000 * 1000 - 10000;
    let (worker, ingestion, lease, feed) = setup(start);
    worker
        .accept(
            bar(start + 3000, 10.0, false),
            &ingestion,
            &lease,
            &feed,
            "track_1",
        )
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest = format!("http://{}", listener.local_addr().unwrap());
    let (started, received) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (_socket, _) = listener.accept().await.unwrap();
        started.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(worker.clone().run(
        "btcusdt".into(),
        reqwest::Client::new(),
        rest,
        feed.clone(),
        rx,
        ingestion.clone(),
        lease,
    ));
    received.await.unwrap();
    tokio::time::advance(Duration::from_secs(11)).await;
    for _ in 0..64 {
        if ingestion.metrics()[0]
            .1
            .diagnostics
            .get("backfill_retry")
            .copied()
            .unwrap_or(0)
            > 0
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(ingestion.metrics()[0].1.diagnostics["backfill_retry"] > 0);
    assert_eq!(
        worker.symbol("btcusdt").state.lock().unwrap().last,
        Some(start)
    );
    assert_eq!(feed.metrics().accepted, 0);
    stop.send_replace(true);
    task.await.unwrap().unwrap();
    server.abort();
}
