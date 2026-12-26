use super::*;
use crate::ingestion::{
    EventKey, Field, Ingestion, Lease, ORDINARY_TTL_NS, PartitionKey, SourceBatch, SourceUnit,
    validate_source_time,
};
use crate::{
    config::PredictConfig,
    sources::predict::{self, PredictMarket},
};
use pm_contracts::BookFreshness;

pub(super) mod polling;

#[derive(Default)]
struct State {
    markets: Vec<PredictMarket>,
    sessions: HashMap<String, u64>,
    timestamps: HashMap<String, i64>,
    books: OrderBooks,
    ingestion: Ingestion,
    leases: HashMap<String, Lease>,
    ready: HashMap<String, HashSet<String>>,
    oracle_timestamp: Option<i64>,
    epoch: u64,
    rest: Option<polling::Monitor>,
}
impl State {
    fn sync_partitions(&mut self) {
        let mut wanted = HashSet::from(["oracle:1".to_owned()]);
        self.leases.entry("oracle:1".into()).or_insert_with(|| {
            self.ingestion.register(PartitionKey::new(
                predict::SOURCE,
                "chainlink",
                "btcusdt",
                "",
                "1",
            ))
        });
        for market in &self.markets {
            for id in [&market.yes_id, &market.no_id] {
                wanted.insert(id.clone());
                self.leases.entry(id.clone()).or_insert_with(|| {
                    self.ingestion.register(PartitionKey::new(
                        predict::SOURCE,
                        "orderbook",
                        &market.symbol,
                        &market.market_id,
                        id,
                    ))
                });
            }
        }
        let retired: Vec<_> = self
            .leases
            .keys()
            .filter(|id| !wanted.contains(*id))
            .cloned()
            .collect();
        for id in retired {
            self.ingestion.retire(&self.leases.remove(&id).unwrap());
            self.books.remove(&id);
            self.timestamps.remove(&id);
            for ready in self.ready.values_mut() {
                ready.remove(&id);
            }
        }
    }
}

impl MarketDataApplication {
    pub(super) async fn start_predict(
        &mut self,
        config: PredictConfig,
        updates: watch::Sender<Vec<PredictMarket>>,
    ) -> Result<()> {
        let api_key = std::env::var(&config.api_key_env)
            .map_err(|_| crate::Error::Invalid("Predict discovery API key is missing".into()))?;
        let discovery = predict::Discovery::new(&config.api_base_url, &api_key)?;
        let markets = discovery.discover(time::now_ns()).await?;
        capture(&self.feed, &markets);
        updates.send_replace(markets.clone());
        let state = Arc::new(Mutex::new(State {
            markets: markets.clone(),
            ingestion: self.ingestion.clone(),
            ..Default::default()
        }));
        state.lock().unwrap().sync_partitions();
        let handles = super::subscriptions::spawn_group(
            &config.ws_urls,
            self.stop.subscribe(),
            |index, url| {
                let track = if index == 0 {
                    "predict-public".to_string()
                } else {
                    format!("predict-public-track-{}", index + 1)
                };
                let mut connection = ConnectionConfig::new(track.clone(), url.into());
                connection.heartbeat_reply = Some(predict::heartbeat_reply);
                connection.reconnect_notice = Some(predict::reconnect_notice);
                connection.subscription_update = Some(predict::subscription_changes);
                let (sessions, feed, name) = (state.clone(), self.feed.clone(), track.clone());
                connection.session_changed = Some(Arc::new(move |session| {
                    change_session(&sessions, &feed, &name, session);
                }));
                let (handler_state, feed, failure) =
                    (state.clone(), self.feed.clone(), self.failure.clone());
                Ok((
                    connection,
                    TrackSettings {
                        subscriptions: predict::subscriptions(&markets),
                        ..Default::default()
                    },
                    Arc::new(move |raw| {
                        let (state, feed, failure, track) = (
                            handler_state.clone(),
                            feed.clone(),
                            failure.clone(),
                            track.clone(),
                        );
                        async move {
                            let result = handle_message(raw, &track, &state, &feed);
                            if let Err(error) = &result {
                                failure.lock().unwrap().get_or_insert_with(|| {
                                    format!("Predict protocol rejected: {error}")
                                });
                            }
                            result
                        }
                        .boxed()
                    }),
                ))
            },
        )?;
        if config.rest_polling.enabled {
            let monitor = polling::Monitor::default();
            state.lock().unwrap().rest = Some(monitor.clone());
            self.predict_rest = Some(monitor.clone());
            match polling::Pool::open(&config, &api_key, monitor.clone()) {
                Ok(pool) => self.tasks.push(tokio::spawn(pool.run(
                    state.clone(),
                    self.feed.clone(),
                    self.stop.subscribe(),
                ))),
                Err(reason) => {
                    monitor.lock().unwrap().status = reason;
                    tracing::warn!(reason, "Predict REST 未启动，继续使用 WSS");
                }
            }
        }
        let controllers: Vec<_> = handles.iter().map(|h| h.settings.clone()).collect();
        self.tracks.extend(handles);
        let (feed, mut stop) = (self.feed.clone(), self.stop.subscribe());
        self.tasks.push(tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs_f64(config.discovery_interval_seconds));
            tick.tick().await;
            loop {
                tokio::select! { _ = stop.changed() => break, _ = tick.tick() => {} }
                let found = tokio::select! { _ = stop.changed() => break, found = discovery.discover(time::now_ns()) => found };
                match found {
                    Ok(markets) => {
                        let mut s = state.lock().unwrap();
                        if s.markets != markets {
                            capture(&feed, &markets);
                            s.epoch = s.epoch.wrapping_add(1);
                            s.markets = markets.clone();
                            s.sync_partitions();
                            let ids: HashSet<_> = markets.iter().flat_map(|m| [m.yes_id.clone(), m.no_id.clone()]).collect();
                            s.timestamps.retain(|id, _| ids.contains(id));
                            updates.send_replace(markets.clone());
                            for controller in &controllers {
                                controller.send_modify(|settings| {
                                    settings.subscriptions = predict::subscriptions(&markets);
                                });
                            }
                        }
                    }
                    Err(error) => tracing::warn!(%error, "Predict metadata unavailable; no new market admitted"),
                }
            }
            Ok(())
        }));
        Ok(())
    }
}

fn capture(feed: &LiveDataFeed, markets: &[PredictMarket]) {
    for market in markets {
        let now = time::now_ns();
        feed.capture_metadata(MetadataRecord {
            source: predict::SOURCE.into(),
            stream: "market_definition".into(),
            key: market.market_id.clone(),
            event_id: format!(
                "predict:metadata:{}:{}",
                market.market_id,
                crate::records::fingerprint(&serde_json::to_value(market).unwrap())
            ),
            ts_event_ns: now,
            ts_init_ns: now,
            server_time_source: "local_discovery".into(),
            ingest_track: Some("discovery".into()),
            payload: serde_json::to_value(market).unwrap(),
        });
    }
}

fn change_session(state: &Mutex<State>, feed: &LiveDataFeed, track: &str, session: Option<u64>) {
    let mut s = state.lock().unwrap();
    s.sync_partitions();
    s.ready.remove(track);
    let previous = if let Some(session) = session {
        s.sessions.insert(track.into(), session)
    } else {
        s.sessions.remove(track)
    };
    if previous.is_none() || session.is_some() {
        return;
    }
    let invalid: Vec<_> = s
        .timestamps
        .iter()
        .filter(|(id, _)| s.books.is_synced(id) && !s.ready.values().any(|r| r.contains(*id)))
        .map(|(id, ts)| (id.clone(), *ts))
        .collect();
    if invalid.is_empty() {
        return;
    }
    s.epoch = s.epoch.wrapping_add(1);
    for (id, _) in &invalid {
        s.books.remove(id);
    }
    for market in s
        .markets
        .iter()
        .filter(|m| invalid.iter().any(|(id, _)| id == &m.yes_id))
    {
        let now = time::now_ns();
        feed.capture_metadata(MetadataRecord {
            source: predict::SOURCE.into(),
            stream: "transport_gap".into(),
            key: market.market_id.clone(),
            event_id: format!("predict:gap:{}:{now}", market.market_id),
            ts_event_ns: now,
            ts_init_ns: now,
            server_time_source: "local_connection".into(),
            ingest_track: Some(track.into()),
            payload: serde_json::json!({"connected":false}),
        });
    }
    // 保留时间水位，重连后的旧帧或重复帧不能恢复盘口有效性。
    for (instrument, source_ns) in &invalid {
        feed.publish_book_freshness(&BookFreshness {
            instrument_id: instrument.clone(),
            received_ns: time::now_ns(),
            source_ns: *source_ns,
            valid: false,
        });
    }
}

fn handle_message(
    raw: RawMessage,
    track: &str,
    state: &Mutex<State>,
    feed: &LiveDataFeed,
) -> Result<()> {
    let mut s = state.lock().unwrap();
    if s.sessions.get(track) != Some(&raw.session_id) {
        return Ok(());
    }
    s.sync_partitions();
    let message = predict::protocol::parse_message_with_payload(
        &raw.text,
        &s.markets,
        track,
        raw.received_at_ns,
        feed.capture_enabled(),
    )?;
    accept_message(&mut s, feed, track, raw.received_at_ns, message)
}

fn accept_message(
    s: &mut State,
    feed: &LiveDataFeed,
    track: &str,
    received: i64,
    message: predict::Message,
) -> Result<()> {
    let ingestion = s.ingestion.clone();
    match message {
        predict::Message::Oracle(record) => {
            let lease = s.leases["oracle:1"].clone();
            let unit = SourceUnit::record(&lease, &record)?;
            let ts = record.envelope().ts_event_ns;
            let mut late = false;
            ingestion.ingest(SourceBatch { units: vec![unit] }, track, |a| {
                if a.accepted.is_empty() {
                    return Ok(());
                }
                validate_source_time(ts, received)?;
                if s.oracle_timestamp.is_some_and(|t| ts <= t)
                    || received.saturating_sub(ts) > ORDINARY_TTL_NS as i64
                {
                    late = true;
                    feed.capture_event(record.clone());
                    return Ok(());
                }
                s.oracle_timestamp = Some(ts);
                feed.publish_ready(record.clone());
                Ok(())
            })?;
            if late {
                ingestion.diagnose(&lease, "late_drop");
            }
        }
        predict::Message::UnavailableBook {
            instruments,
            source_ns,
            payload,
        } => {
            validate_source_time(source_ns, received)?;
            if received.saturating_sub(source_ns) > ORDINARY_TTL_NS as i64 {
                for id in &instruments {
                    ingestion.diagnose(&s.leases[id], "late_drop");
                }
                return Ok(());
            }
            let units = instruments
                .iter()
                .map(|id| SourceUnit {
                    lease: s.leases[id].clone(),
                    key: EventKey::Timestamp(source_ns),
                    content: vec![
                        Field::from(&payload["data"]["bids"]),
                        Field::from(&payload["data"]["asks"]),
                    ],
                })
                .collect();
            let mut conflicts = Vec::new();
            ingestion.ingest(SourceBatch { units }, track, |a| {
                conflicts = a.conflicts.clone();
                let mut accepted = false;
                for &i in &a.accepted {
                    let instrument = &instruments[i];
                    if s.timestamps
                        .get(instrument)
                        .is_some_and(|t| source_ns <= *t)
                    {
                        continue;
                    }
                    accepted = true;
                    s.timestamps.insert(instrument.clone(), source_ns);
                    feed.publish_book_freshness(&BookFreshness {
                        instrument_id: instrument.clone(),
                        source_ns,
                        received_ns: received,
                        valid: false,
                    });
                }
                if !accepted {
                    return Ok(());
                }
                feed.capture_metadata(MetadataRecord {
                    source: predict::SOURCE.into(),
                    stream: "invalid_orderbook".into(),
                    key: instruments[0].clone(),
                    event_id: format!("crossed:{}:{source_ns}", instruments[0]),
                    ts_event_ns: source_ns,
                    ts_init_ns: received,
                    server_time_source: "predict_update_timestamp_ms".into(),
                    ingest_track: Some(track.into()),
                    payload: payload.clone(),
                });
                Ok(())
            })?;
            if !conflicts.is_empty() {
                capture_conflict(feed, track, received, source_ns, &instruments[0], payload);
            }
            for i in conflicts {
                ingestion.diagnose(&s.leases[&instruments[i]], "conflict_first_wins");
            }
        }
        predict::Message::Books(records) => {
            let source_ns = records[0].envelope().ts_event_ns;
            validate_source_time(source_ns, received)?;
            if received.saturating_sub(source_ns) > ORDINARY_TTL_NS as i64 {
                for r in &records {
                    if let CanonicalEvent::OrderBookSnapshot(b) = &r.event {
                        ingestion.diagnose(&s.leases[&b.instrument_id], "late_drop");
                    }
                }
                return Ok(());
            }
            let units = records
                .iter()
                .map(|r| {
                    let CanonicalEvent::OrderBookSnapshot(b) = &r.event else {
                        unreachable!()
                    };
                    SourceUnit::record(&s.leases[&b.instrument_id], r)
                })
                .collect::<Result<Vec<_>>>()?;
            // 只有真实的 WSS 会话能维持同步。REST 抢先时，迟到的同帧 WSS 仍可标记就绪。
            if s.sessions.contains_key(track) {
                for record in &records {
                    let CanonicalEvent::OrderBookSnapshot(b) = &record.event else {
                        unreachable!()
                    };
                    if s.timestamps.get(&b.instrument_id).is_none_or(|last| {
                        source_ns > *last
                            || source_ns == *last && s.books.is_synced(&b.instrument_id)
                    }) {
                        s.ready
                            .entry(track.into())
                            .or_default()
                            .insert(b.instrument_id.clone());
                    }
                }
            }
            let mut conflicts = Vec::new();
            let mut late = Vec::new();
            let mut published = false;
            ingestion.ingest(SourceBatch { units }, track, |a| {
                conflicts = a.conflicts.clone();
                let mut batch = Vec::new();
                let mut freshness = Vec::new();
                for &i in &a.accepted {
                    let record = records[i].clone();
                    let CanonicalEvent::OrderBookSnapshot(book) = &record.event else {
                        unreachable!()
                    };
                    let id = book.instrument_id.clone();
                    let ts = book.envelope.ts_event_ns;
                    if s.timestamps.get(&id).is_some_and(|last| ts <= *last) {
                        late.push(id);
                        continue;
                    }
                    s.timestamps.insert(id.clone(), ts);
                    let update = s.books.process(&record.event)?;
                    batch.push(record);
                    batch.extend(update.quotes);
                    freshness.extend(update.freshness);
                }
                published = feed.publish_batch_ready(batch);
                for update in freshness {
                    feed.publish_book_freshness(&update);
                }
                Ok(())
            })?;
            if let Some(health) = &s.rest {
                health.lock().unwrap().book(
                    records[0].envelope(),
                    published,
                    !conflicts.is_empty(),
                    !late.is_empty(),
                );
            }
            if !conflicts.is_empty() {
                capture_conflict(
                    feed,
                    track,
                    received,
                    source_ns,
                    &records[0].envelope().key,
                    records[0].raw_payload.clone(),
                );
            }
            for i in conflicts {
                let CanonicalEvent::OrderBookSnapshot(b) = &records[i].event else {
                    unreachable!()
                };
                ingestion.diagnose(&s.leases[&b.instrument_id], "conflict_first_wins");
            }
            for id in late {
                ingestion.diagnose(&s.leases[&id], "late_drop");
            }
        }
        _ => {}
    }
    Ok(())
}

fn capture_conflict(
    feed: &LiveDataFeed,
    track: &str,
    received: i64,
    source: i64,
    key: &str,
    payload: Value,
) {
    if !feed.capture_enabled() {
        return;
    }
    feed.capture_metadata(MetadataRecord {
        source: predict::SOURCE.into(),
        stream: "identity_conflict".into(),
        key: key.into(),
        event_id: format!(
            "predict:conflict:{key}:{source}:{}",
            crate::records::fingerprint(&payload)
        ),
        ts_event_ns: source,
        ts_init_ns: received,
        server_time_source: "predict_update_timestamp_ms".into(),
        ingest_track: Some(track.into()),
        payload,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn system_notice_reconnects_and_resubscribes_before_server_close() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = ConnectionConfig::new(
            "test".into(),
            format!("ws://{}", listener.local_addr().unwrap()),
        );
        config.reconnect_notice = Some(predict::reconnect_notice);
        config.reconnect_min = Duration::from_millis(10);
        let (stop, rx) = watch::channel(false);
        let settings = TrackSettings {
            subscriptions: predict::subscriptions(&[]),
            ..Default::default()
        };
        let subscription = Message::Text(settings.subscriptions[0].clone().into());
        let handle = reconnect::spawn(
            config,
            settings,
            rx,
            Arc::new(|_| async { panic!("系统通知不应进入行情处理") }.boxed()),
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            let mut first = accept_async(listener.accept().await.unwrap().0).await.unwrap();
            assert_eq!(first.next().await.unwrap().unwrap(), subscription);
            first.send(Message::Text(json!({"type":"M","topic":"system","data":{"event":"reconnect","reason":"server_shutdown","graceMs":7000}}).to_string().into())).await.unwrap();
            let mut next = accept_async(listener.accept().await.unwrap().0).await.unwrap();
            assert_eq!(next.next().await.unwrap().unwrap(), subscription);
            stop.send_replace(true);
            handle.join().await.unwrap();
        }).await.unwrap();
    }

    const TRACK_A: &str = "predict-public";
    const TRACK_B: &str = "predict-public-track-2";
    const BASE_MS: i64 = 1_700_000_000_000;

    pub(super) fn market() -> PredictMarket {
        PredictMarket {
            condition_id: None,
            yes_token_id: None,
            no_token_id: None,
            fee_rate_bps: None,
            slug: "btc-updown-5m-1700000000".into(),
            market_id: "1".into(),
            category_id: "2".into(),
            start_ns: 1_700_000_000_000_000_000,
            expiry_ns: 1_700_000_300_000_000_000,
            yes_id: "yes".into(),
            no_id: "no".into(),
            price_feed_id: 1,
            symbol: "btcusdt".into(),
            decimal_precision: 2,
            trading_enabled: true,
        }
    }

    pub(super) fn frame(session: u64, ms: i64) -> RawMessage {
        RawMessage {
            text: json!({"type":"M","topic":"predictOrderbook/1","data":{"marketId":1,"version":1,"updateTimestampMs":ms,"bids":[[0.4,3]],"asks":[[0.6,4]]}}).to_string(),
            received_at_ns: (ms + 100) * 1_000_000,
            session_id: session,
        }
    }

    #[test]
    fn skipping_book_payload_preserves_events_and_validation() {
        let raw = frame(1, BASE_MS);
        let v: Value = serde_json::from_str(&raw.text).unwrap();
        let markets = [market()];
        let parse = |keep| {
            predict::protocol::parse_message_with_payload(
                &raw.text,
                &markets,
                TRACK_A,
                raw.received_at_ns,
                keep,
            )
            .unwrap()
        };
        let predict::Message::Books(original) =
            predict::parse_message(&raw.text, &markets, TRACK_A, raw.received_at_ns).unwrap()
        else {
            panic!("expected public book")
        };
        assert_eq!(original.len(), 2);
        for keep in [true, false] {
            let predict::Message::Books(records) = parse(keep) else {
                panic!("expected book")
            };
            assert_eq!(records.len(), original.len());
            for (record, full) in records.iter().zip(&original) {
                assert_eq!(full.raw_payload, v);
                assert_eq!(record.event, full.event);
                assert_eq!(&record.raw_payload, if keep { &v } else { &Value::Null });
            }
            let mut invalid = v.clone();
            invalid["data"]["bids"][0][1] = json!(-1);
            assert!(
                predict::protocol::parse_message_with_payload(
                    &invalid.to_string(),
                    &markets,
                    TRACK_A,
                    raw.received_at_ns,
                    keep
                )
                .is_err()
            );
        }
    }

    #[test]
    fn numeric_books_and_fallback_share_schema_and_conflict_rules() {
        let raw = frame(1, BASE_MS);
        let markets = [market()];
        let parse = |text: &str| {
            predict::protocol::parse_message_with_payload(
                text,
                &markets,
                TRACK_A,
                raw.received_at_ns,
                false,
            )
        };
        let mut msg: Value = serde_json::from_str(&raw.text).unwrap();
        msg["data"]["bids"] = json!([["0.4", "3"]]);
        let predict::Message::Books(quoted) = parse(&msg.to_string()).unwrap() else {
            panic!()
        };
        let predict::Message::Books(numeric) = parse(&raw.text).unwrap() else {
            panic!()
        };
        assert_eq!(quoted[0].event, numeric[0].event);
        msg["data"]["bids"] = json!([[0.7, 3]]);
        let predict::Message::UnavailableBook { payload, .. } = parse(&msg.to_string()).unwrap()
        else {
            panic!()
        };
        assert_eq!(payload, msg);
        for (field, invalid) in [
            ("bids", json!([[0.421, 3]])),
            ("bids", json!([[0.4, 1], [0.4, 2]])),
            ("asks", json!([[0.8, 1, 2]])),
            ("marketId", json!(2)),
            ("version", json!(2)),
            ("updateTimestampMs", json!(i64::MAX)),
        ] {
            let mut v: Value = serde_json::from_str(&raw.text).unwrap();
            v["data"][field] = invalid;
            assert!(parse(&v.to_string()).is_err(), "{field}");
        }
        msg["data"] = json!([1, 1, BASE_MS, [[0.4, 2]], [[0.6, 3]]]);
        assert!(parse(&msg.to_string()).is_err());
        assert!(parse(&json!(["M", "predictOrderbook/1", msg["data"]]).to_string()).is_err());
    }

    #[test]
    fn old_sessions_snapshots_and_duplicate_frames_do_not_refresh_books() {
        let state = Mutex::new(State {
            markets: vec![market()],
            sessions: HashMap::from([(TRACK_A.into(), 2)]),
            ..Default::default()
        });
        let feed = LiveDataFeed::new(100, None).unwrap();
        let freshness = Arc::new(Mutex::new(Vec::new()));
        let recorded = freshness.clone();
        feed.subscribe_book_callback(move |f| recorded.lock().unwrap().push(f.clone()));
        handle_message(frame(1, BASE_MS + 100), TRACK_A, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, 0);
        handle_message(frame(2, BASE_MS + 100), TRACK_A, &state, &feed).unwrap();
        let n = feed.metrics().accepted;
        handle_message(frame(2, BASE_MS + 100), TRACK_A, &state, &feed).unwrap();
        handle_message(frame(2, BASE_MS), TRACK_A, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, n);
        assert_eq!(freshness.lock().unwrap().len(), 2);
        let mut crossed = frame(2, BASE_MS + 200);
        let mut payload: Value = serde_json::from_str(&crossed.text).unwrap();
        payload["data"]["bids"] = json!([[0.7, 3]]);
        crossed.text = payload.to_string();
        handle_message(crossed.clone(), TRACK_A, &state, &feed).unwrap();
        handle_message(crossed, TRACK_A, &state, &feed).unwrap();
        handle_message(frame(2, BASE_MS + 200), TRACK_A, &state, &feed).unwrap();
        assert_eq!(freshness.lock().unwrap().len(), 4);
        assert!(
            freshness
                .lock()
                .unwrap()
                .iter()
                .rev()
                .take(2)
                .all(|f| !f.valid)
        );
        handle_message(frame(2, BASE_MS + 300), TRACK_A, &state, &feed).unwrap();
        assert!(
            freshness
                .lock()
                .unwrap()
                .iter()
                .rev()
                .take(2)
                .all(|f| f.valid)
        );
    }

    #[test]
    fn hybrid_sources_publish_one_batch_with_first_receipt_and_only_ws_keeps_sync() {
        let state = Mutex::new(State {
            markets: vec![market()],
            ..Default::default()
        });
        let feed = LiveDataFeed::new(100, None).unwrap();
        let batches = Arc::new(Mutex::new(Vec::new()));
        let log = batches.clone();
        feed.subscribe_batch_callback(move |events| {
            log.lock().unwrap().push(
                events
                    .iter()
                    .filter_map(|e| {
                        let CanonicalEvent::OrderBookSnapshot(book) = e else {
                            return None;
                        };
                        Some(book.envelope.clone())
                    })
                    .collect::<Vec<_>>(),
            );
        });
        let updates = Arc::new(Mutex::new(Vec::new()));
        let log = updates.clone();
        feed.subscribe_book_callback(move |u| log.lock().unwrap().push(u.valid));
        let rest = |ms: i64, delay: i64| {
            let received = (ms + delay) * 1_000_000;
            let v = json!({"success":true,"data":{"marketId":1,"updateTimestampMs":ms,
                "bids":[[0.4,3]],"asks":[[0.6,4]]}});
            let msg = predict::protocol::parse_book(
                v,
                &market(),
                "predict-rest",
                received,
                feed.capture_enabled(),
            )
            .unwrap();
            assert!(matches!(&msg, predict::Message::Books(records)
                if records.iter().all(|r| r.raw_payload.is_null())));
            accept_message(
                &mut state.lock().unwrap(),
                &feed,
                "predict-rest",
                received,
                msg,
            )
            .unwrap();
        };
        change_session(&state, &feed, TRACK_A, Some(1));
        change_session(&state, &feed, TRACK_B, Some(2));
        handle_message(frame(1, BASE_MS), TRACK_A, &state, &feed).unwrap();
        rest(BASE_MS, 101);
        rest(BASE_MS + 150, 3);
        rest(BASE_MS + 150, 10);
        handle_message(frame(2, BASE_MS + 150), TRACK_B, &state, &feed).unwrap();
        handle_message(frame(1, BASE_MS + 150), TRACK_A, &state, &feed).unwrap();
        rest(BASE_MS + 100, 180);
        let batches = batches.lock().unwrap();
        assert_eq!(batches.len(), 2);
        for (batch, track, ms, delay) in [
            (&batches[0], TRACK_A, BASE_MS, 100),
            (&batches[1], "predict-rest", BASE_MS + 150, 3),
        ] {
            assert_eq!(batch.len(), 2);
            for e in batch {
                assert_eq!(e.source, "predict_public");
                assert_eq!(e.ingest_track.as_deref(), Some(track));
                assert_eq!(e.ts_event_ns, ms * 1_000_000);
                assert_eq!(e.ts_init_ns, (ms + delay) * 1_000_000);
            }
        }
        change_session(&state, &feed, TRACK_A, None);
        assert_eq!(updates.lock().unwrap().len(), 4);
        change_session(&state, &feed, TRACK_B, None);
        assert_eq!(
            *updates.lock().unwrap(),
            [true, true, true, true, false, false]
        );
    }

    #[test]
    fn dual_tracks_dedupe_by_market_timestamp_before_book_mutation() {
        let state = Mutex::new(State {
            markets: vec![market()],
            ..Default::default()
        });
        let feed = LiveDataFeed::new(100, None).unwrap();
        let freshness = Arc::new(Mutex::new(Vec::new()));
        let recorded = freshness.clone();
        feed.subscribe_book_callback(move |f| recorded.lock().unwrap().push(f.clone()));
        change_session(&state, &feed, TRACK_A, Some(1));
        change_session(&state, &feed, TRACK_B, Some(1));
        handle_message(frame(1, BASE_MS), TRACK_A, &state, &feed).unwrap();
        let n = feed.metrics().accepted;
        let mut duplicate = frame(1, BASE_MS);
        let mut payload: Value = serde_json::from_str(&duplicate.text).unwrap();
        payload["data"]["bids"] = json!([[0.5, 9]]);
        duplicate.text = serde_json::to_string_pretty(&payload).unwrap();
        duplicate.received_at_ns += 10_000_000;
        handle_message(duplicate, TRACK_B, &state, &feed).unwrap();
        handle_message(frame(1, BASE_MS - 1), TRACK_B, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, n);
        assert_eq!(freshness.lock().unwrap().len(), 2);
        handle_message(frame(1, BASE_MS + 1), TRACK_B, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, n + 2);
        assert_eq!(freshness.lock().unwrap().len(), 4);
    }

    #[test]
    fn book_dedup_preserves_side_and_quantity_and_commits_only_after_delivery() {
        let ingestion = Ingestion::default();
        let lease = ingestion.register(PartitionKey::new(
            predict::SOURCE,
            "orderbook",
            "btcusdt",
            "1",
            "yes",
        ));
        let raw = frame(1, BASE_MS);
        let predict::Message::Books(records) =
            predict::parse_message(&raw.text, &[market()], TRACK_A, raw.received_at_ns).unwrap()
        else {
            panic!("expected book")
        };
        let batch = |record| SourceBatch {
            units: vec![SourceUnit::record(&lease, record).unwrap()],
        };
        let first = &records[0];
        assert!(
            ingestion
                .ingest(batch(first), TRACK_A, |_| Err(crate::Error::Invalid(
                    "delivery".into()
                )))
                .is_err()
        );
        let accept = |record| {
            ingestion
                .ingest(batch(record), TRACK_B, |_| Ok(()))
                .unwrap()
        };
        assert_eq!(accept(first).accepted, [0]);
        let duplicate = accept(first);
        assert!(duplicate.accepted.is_empty() && duplicate.conflicts.is_empty());

        let mut changed = first.clone();
        let CanonicalEvent::OrderBookSnapshot(book) = &mut changed.event else {
            unreachable!()
        };
        book.bids[0].quantity += 1.;
        assert_eq!(accept(&changed).conflicts, [0]);
        let mut moved = first.clone();
        let CanonicalEvent::OrderBookSnapshot(book) = &mut moved.event else {
            unreachable!()
        };
        book.bids.append(&mut book.asks);
        assert_eq!(accept(&moved).conflicts, [0]);
        ingestion
            .ingest_verified(batch(&changed), "recovery", |_| Ok(()))
            .unwrap();
        assert!(accept(&changed).conflicts.is_empty());
        assert_eq!(accept(first).conflicts, [0]);
    }

    #[test]
    fn equal_timestamps_in_different_markets_are_independent() {
        let mut second = market();
        second.market_id = "2".into();
        second.yes_id = "yes-2".into();
        second.no_id = "no-2".into();
        let state = Mutex::new(State {
            markets: vec![market(), second],
            ..Default::default()
        });
        let feed = LiveDataFeed::new(100, None).unwrap();
        change_session(&state, &feed, TRACK_A, Some(1));
        handle_message(frame(1, BASE_MS), TRACK_A, &state, &feed).unwrap();
        let n = feed.metrics().accepted;
        let mut other = frame(1, BASE_MS);
        let mut payload: Value = serde_json::from_str(&other.text).unwrap();
        payload["topic"] = json!("predictOrderbook/2");
        payload["data"]["marketId"] = json!(2);
        other.text = payload.to_string();
        handle_message(other, TRACK_A, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, 2 * n);
        assert_eq!(state.lock().unwrap().timestamps.len(), 4);
    }

    #[test]
    fn isolated_track_recovery_and_total_disconnect_preserve_watermarks() {
        let state = Mutex::new(State {
            markets: vec![market()],
            ..Default::default()
        });
        let feed = LiveDataFeed::new(100, None).unwrap();
        let freshness = Arc::new(Mutex::new(Vec::new()));
        let recorded = freshness.clone();
        feed.subscribe_book_callback(move |f| recorded.lock().unwrap().push(f.clone()));
        change_session(&state, &feed, TRACK_A, Some(1));
        change_session(&state, &feed, TRACK_B, Some(1));
        handle_message(frame(1, BASE_MS), TRACK_A, &state, &feed).unwrap();
        let n = feed.metrics().accepted;
        handle_message(frame(1, BASE_MS), TRACK_B, &state, &feed).unwrap();
        change_session(&state, &feed, TRACK_A, None);
        handle_message(frame(1, BASE_MS + 1), TRACK_A, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, n);
        change_session(&state, &feed, TRACK_A, Some(2));
        handle_message(frame(2, BASE_MS), TRACK_A, &state, &feed).unwrap();
        handle_message(frame(1, BASE_MS + 1), TRACK_A, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, n);
        assert_eq!(freshness.lock().unwrap().len(), 2);
        handle_message(frame(1, BASE_MS + 1), TRACK_B, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, n + 2);
        change_session(&state, &feed, TRACK_A, None);
        change_session(&state, &feed, TRACK_B, None);
        assert_eq!(freshness.lock().unwrap().len(), 6);
        assert!(
            freshness
                .lock()
                .unwrap()
                .iter()
                .rev()
                .take(2)
                .all(|f| !f.valid)
        );
        change_session(&state, &feed, TRACK_B, Some(2));
        handle_message(frame(2, BASE_MS + 1), TRACK_B, &state, &feed).unwrap();
        handle_message(frame(2, BASE_MS), TRACK_B, &state, &feed).unwrap();
        assert_eq!(freshness.lock().unwrap().len(), 6);
        handle_message(frame(2, BASE_MS + 2), TRACK_B, &state, &feed).unwrap();
        assert_eq!(freshness.lock().unwrap().len(), 8);
        assert!(
            freshness
                .lock()
                .unwrap()
                .iter()
                .rev()
                .take(2)
                .all(|f| f.valid)
        );
    }

    #[test]
    fn dual_track_oracle_duplicates_use_shared_ingestion_without_changing_ids() {
        let state = Mutex::new(State::default());
        let feed = LiveDataFeed::new(100, None).unwrap();
        change_session(&state, &feed, TRACK_A, Some(1));
        change_session(&state, &feed, TRACK_B, Some(1));
        let mut raw = frame(1, BASE_MS);
        raw.text = json!({"type":"M","topic":"chainlinkAssetPriceUpdate/1","data":{"priceFeedId":1,"price":60000.0,"publishTime":BASE_MS / 1000}}).to_string();
        handle_message(raw.clone(), TRACK_A, &state, &feed).unwrap();
        handle_message(raw, TRACK_B, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, 1);
        assert_eq!(state.lock().unwrap().ingestion.metrics()[0].1.duplicate, 1);
    }

    #[test]
    fn connected_track_without_snapshot_cannot_keep_disconnected_book_live() {
        let state = Mutex::new(State {
            markets: vec![market()],
            ..Default::default()
        });
        let feed = LiveDataFeed::new(100, None).unwrap();
        change_session(&state, &feed, TRACK_A, Some(1));
        change_session(&state, &feed, TRACK_B, Some(1));
        handle_message(frame(1, BASE_MS), TRACK_A, &state, &feed).unwrap();
        change_session(&state, &feed, TRACK_A, None);
        assert!(!state.lock().unwrap().books.is_synced("yes"));
        handle_message(frame(1, BASE_MS), TRACK_B, &state, &feed).unwrap();
        assert!(!state.lock().unwrap().books.is_synced("yes"));
        handle_message(frame(1, BASE_MS + 1), TRACK_B, &state, &feed).unwrap();
        assert!(state.lock().unwrap().books.is_synced("yes"));
    }

    #[test]
    fn initial_expired_snapshot_is_not_a_baseline_and_rotation_releases_partitions() {
        let state = Mutex::new(State {
            markets: vec![market()],
            ..Default::default()
        });
        let feed = LiveDataFeed::new(100, None).unwrap();
        change_session(&state, &feed, TRACK_A, Some(1));
        let mut stale = frame(1, BASE_MS);
        stale.received_at_ns += 121_000_000_000;
        handle_message(stale, TRACK_A, &state, &feed).unwrap();
        assert_eq!(feed.metrics().accepted, 0);
        let mut s = state.lock().unwrap();
        assert_eq!(s.ingestion.metrics().len(), 3);
        s.markets.clear();
        s.sync_partitions();
        assert_eq!(s.ingestion.metrics().len(), 1);
    }
}
