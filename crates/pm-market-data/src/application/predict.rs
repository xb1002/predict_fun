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

// 两个方向都按 YES 价格上报。这里只传风险线索，不把公开的待结算量记成自己的成交。
fn pending_bids(
    data: &serde_json::Value,
    yes: bool,
    best: Option<u16>,
    source_ns: i64,
    previous: &mut HashMap<u16, (f64, i64)>,
) -> Vec<(u16, i64)> {
    let mut current = HashMap::new();
    let levels = data["settlementsPending"][if yes { "bids" } else { "asks" }]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|level| {
            let price = level[0].as_f64()?;
            let amount = level[1].as_f64()?;
            if !(0.0..=1.0).contains(&price) || amount <= 0.0 {
                return None;
            }
            let tick = (price * 1000.).round() as u16;
            let bid = if yes { tick } else { 1000 - tick };
            // 价位从深档变成买一时，原有的待结算量仍保留原来的时间。
            let since = previous
                .get(&bid)
                .filter(|(prior, _)| *prior == amount)
                .map_or(source_ns, |(_, since)| *since);
            current.insert(bid, (amount, since));
            (bid >= best.unwrap_or(0)).then_some((bid, since))
        })
        .collect();
    *previous = current;
    levels
}

#[derive(Default)]
struct State {
    markets: Vec<PredictMarket>,
    sessions: HashMap<String, u64>,
    timestamps: HashMap<String, i64>,
    pending_bids: HashMap<String, HashMap<u16, (f64, i64)>>,
    books: OrderBooks,
    ingestion: Ingestion,
    leases: HashMap<String, Lease>,
    ready: HashMap<String, HashSet<String>>,
    oracle_timestamp: Option<i64>,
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
            self.pending_bids.remove(&id);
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
    for (id, _) in &invalid {
        s.books.remove(id);
        s.pending_bids.remove(id);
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
            best_bid_milli: None,
            pending_bid_milli: vec![],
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
    let ingestion = s.ingestion.clone();
    match predict::parse_message(&raw.text, &s.markets, track, raw.received_at_ns)? {
        predict::Message::Oracle(record) => {
            let lease = s.leases["oracle:1"].clone();
            let unit = SourceUnit::record(&lease, &record)?;
            let ts = record.envelope().ts_event_ns;
            let mut late = false;
            ingestion.ingest(SourceBatch { units: vec![unit] }, track, |a| {
                if a.accepted.is_empty() {
                    return Ok(());
                }
                validate_source_time(ts, raw.received_at_ns)?;
                if s.oracle_timestamp.is_some_and(|t| ts <= t)
                    || raw.received_at_ns.saturating_sub(ts) > ORDINARY_TTL_NS as i64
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
            validate_source_time(source_ns, raw.received_at_ns)?;
            if raw.received_at_ns.saturating_sub(source_ns) > ORDINARY_TTL_NS as i64 {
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
                    s.pending_bids.remove(instrument);
                    feed.publish_book_freshness(&BookFreshness {
                        instrument_id: instrument.clone(),
                        source_ns,
                        received_ns: raw.received_at_ns,
                        valid: false,
                        best_bid_milli: None,
                        pending_bid_milli: vec![],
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
                    ts_init_ns: raw.received_at_ns,
                    server_time_source: "predict_update_timestamp_ms".into(),
                    ingest_track: Some(track.into()),
                    payload,
                });
                Ok(())
            })?;
            if !conflicts.is_empty() {
                capture_conflict(
                    feed,
                    track,
                    raw.received_at_ns,
                    source_ns,
                    &instruments[0],
                    serde_json::from_str(&raw.text)?,
                );
            }
            for i in conflicts {
                ingestion.diagnose(&s.leases[&instruments[i]], "conflict_first_wins");
            }
        }
        predict::Message::Books(records) => {
            let source_ns = records[0].envelope().ts_event_ns;
            validate_source_time(source_ns, raw.received_at_ns)?;
            if raw.received_at_ns.saturating_sub(source_ns) > ORDINARY_TTL_NS as i64 {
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
            for record in &records {
                let CanonicalEvent::OrderBookSnapshot(b) = &record.event else {
                    unreachable!()
                };
                if s.timestamps.get(&b.instrument_id).is_none_or(|last| {
                    source_ns > *last || source_ns == *last && s.books.is_synced(&b.instrument_id)
                }) {
                    s.ready
                        .entry(track.into())
                        .or_default()
                        .insert(b.instrument_id.clone());
                }
            }
            let mut conflicts = Vec::new();
            let mut late = Vec::new();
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
                    let mut update = s.books.process(&record.event)?;
                    if let Some(f) = &mut update.freshness {
                        f.pending_bid_milli = pending_bids(
                            &record.raw_payload["data"],
                            i == 0,
                            f.best_bid_milli,
                            ts,
                            s.pending_bids.entry(id).or_default(),
                        );
                    }
                    batch.push(record);
                    batch.extend(update.quotes);
                    freshness.extend(update.freshness);
                }
                feed.publish_batch_ready(batch);
                for update in freshness {
                    feed.publish_book_freshness(&update);
                }
                Ok(())
            })?;
            if !conflicts.is_empty() {
                capture_conflict(
                    feed,
                    track,
                    raw.received_at_ns,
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

    #[test]
    fn pending_bids_use_each_outcomes_axis_and_ignore_better_queues() {
        let data = json!({"settlementsPending":{
            "bids":[[0.91,4.55],[0.92,1.0028],[0.54,8.0],[0.94,0.0]],
            "asks":[[0.089,0.445],[0.99,5.0]]
        }});
        let mut prior = HashMap::new();
        assert_eq!(
            pending_bids(&data, true, Some(550), 1, &mut prior),
            [(910, 1), (920, 1)]
        );
        assert_eq!(
            pending_bids(&data, false, Some(900), 2, &mut prior),
            [(911, 2)]
        );
        assert!(pending_bids(&data, true, Some(960), 3, &mut prior).is_empty());
        assert!(pending_bids(&json!({}), true, None, 4, &mut prior).is_empty());
    }

    #[test]
    fn pending_amount_keeps_its_age_when_the_best_bid_changes() {
        let mut previous = HashMap::new();
        let mut bids = |ts, best, price, amount| {
            let data = json!({"settlementsPending":{"bids":[[price, amount]]}});
            pending_bids(&data, true, Some(best), ts, &mut previous)
        };
        assert!(bids(1, 570, 0.51, 64.8216).is_empty());
        assert_eq!(bids(2, 510, 0.51, 64.8216), [(510, 1)]);
        assert_eq!(bids(3, 510, 0.51, 64.8216), [(510, 1)]);
        assert_eq!(bids(4, 510, 0.51, 66.3516), [(510, 4)]);
        assert!(bids(5, 510, 0.51, 0.).is_empty());
        assert_eq!(bids(6, 510, 0.51, 66.3516), [(510, 6)]);
        assert_eq!(bids(7, 550, 0.91, 4.55), [(910, 7)]);
    }

    const TRACK_A: &str = "predict-public";
    const TRACK_B: &str = "predict-public-track-2";
    const BASE_MS: i64 = 1_700_000_000_000;

    fn market() -> PredictMarket {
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

    fn frame(session: u64, ms: i64) -> RawMessage {
        RawMessage {
            text: json!({"type":"M","topic":"predictOrderbook/1","data":{"marketId":1,"version":1,"updateTimestampMs":ms,"bids":[[0.4,3]],"asks":[[0.6,4]]}}).to_string(),
            received_at_ns: (ms + 100) * 1_000_000,
            session_id: session,
        }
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
