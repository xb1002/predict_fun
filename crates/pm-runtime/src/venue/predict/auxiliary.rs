use crate::{
    config::RuntimeConfig,
    recording::{DecisionRecord, EvaluationQuoteRecord, Recorder},
};
use anyhow::Result;
use pm_contracts::{DecisionContext, TradeIntent, Validate, auxiliary::*};
use pm_market_data::sources::predict::PredictMarket;
use serde_json::json;
use std::collections::BTreeMap;

pub(super) fn market_definition(
    config: &RuntimeConfig,
    m: &PredictMarket,
) -> Result<MarketDefinition> {
    let chain = config.predict_execution.network.chain_id();
    let value = MarketDefinition {
        schema_version: VERSION,
        identity: MarketKey {
            venue: Venue::Predict,
            network: chain.to_string(),
            product: format!("{}-5m", config.symbol),
            native_market_id: m.market_id.clone(),
        },
        slug: m.slug.clone(),
        symbol: config.symbol.clone(),
        start_ns: m.start_ns,
        expiry_ns: m.expiry_ns,
        outcomes: [
            OutcomeIdentity {
                outcome: "YES".into(),
                instrument_id: m.yes_id.clone(),
                token_id: m.yes_token_id.clone(),
                index_set: 1,
            },
            OutcomeIdentity {
                outcome: "NO".into(),
                instrument_id: m.no_id.clone(),
                token_id: m.no_token_id.clone(),
                index_set: 2,
            },
        ],
        condition_id: m.condition_id.clone(),
        chain_id: chain,
        conditional_tokens: pm_nautilus::venue::predict::chain::conditional_tokens(
            chain, false, false,
        )?
        .to_string(),
        feed_id: Some(m.price_feed_id.to_string()),
        product_revision: "chainlink_point_tie_half_v1".into(),
        fee_rate_bps: m.fee_rate_bps,
    };
    value.validate()?;
    Ok(value)
}

pub(super) fn record_run(
    r: &Recorder,
    c: &RuntimeConfig,
    run: &str,
    pricing: &pm_models::engine::PricingEngine,
    adjustments: Option<&crate::adjustments::MarketAdjustments>,
    execution: bool,
    settings: &pm_control::Settings,
) -> Result<()> {
    let now = pm_market_data::time::now_ns();
    let mut record = json!({"schema_version":1,"kind":"run_metadata","run_id":run,
        "timestamp_ns":pm_market_data::time::now_ns(),"instance_id":c.trader_id,"venue":"predict",
        "instance":crate::auxiliary::describe(c)?,"economic_encoding":"auxiliary_v1","adapter_version":ADAPTER_VERSION,
        "strategy_restart_mode":"fresh","strategy_name":c.strategy_name,"strategy":c.strategy,"parameter_revision":settings.revision,
        "symbol":c.symbol,"snapshot":c.snapshot,
        "observation_assumed":!execution,"signal_collateral":c.signal_collateral,
        "execution_available":execution,"execution_state":if execution {"available"} else {"unavailable"},
        "submission_enabled":settings.order_submission_enabled,"evaluation_recording_enabled":c.evaluation_recording_enabled,
        "max_spot_age_ms":c.max_spot_age_ms,"max_book_age_ms":c.max_book_age_ms,
        "quote_sampling":{"interval_ms":c.strategy_recording.evaluation_quote_interval_ms,"clock":"local_visible_timestamp_ns","selection":"first_in_bucket","format":"evaluation_quote_v1"},
        "decision_sampling":{"interval_ms":c.strategy_recording.sample_interval_ms,"clock":"market.timestamp_ns","selection":"last_in_bucket"},
        "signal_recording":if pm_strategies::registry::records_dispatch(&c.strategy_name) { "order_dispatch" } else { "order_signal" },"runtime_timing":c.runtime_timing,"model_runtime":c.model_runtime,
    });
    crate::models::record_models(&mut record, c, pricing)?;
    if let Some(plan) = adjustments {
        record["pricing_adjustments"] = json!(c.pricing_adjustments);
        record["adjustment_id"] = json!(plan.id.as_ref());
        record["width_reference_hash"] = json!(plan.reference_hash.as_deref());
    }
    record.as_object_mut().unwrap().extend(
        settings
            .applied_record("run_metadata", run, now)?
            .as_object()
            .unwrap()
            .clone(),
    );
    record["transport_clock"] = json!("received_wall_to_http_start; transport_intervals_monotonic");
    r.record_critical(record)
}

#[derive(Default)]
pub(super) struct PublicRecording {
    quote_buckets: BTreeMap<String, i64>,
    gaps: BTreeMap<String, String>,
}
impl PublicRecording {
    pub fn gap(
        &mut self,
        r: &Recorder,
        run: &str,
        market: &str,
        now: i64,
        reason: &str,
    ) -> Result<()> {
        if self.gaps.get(market).is_none_or(|old| old != reason) {
            r.record_critical(json!({"schema_version":1,"kind":"evaluation_quote_gap","run_id":run,"market_id":market,"timestamp_ns":now,"reason":reason}))?;
            self.gaps.insert(market.into(), reason.into());
        }
        Ok(())
    }
    pub fn quote(
        &mut self,
        r: &Recorder,
        c: &RuntimeConfig,
        run: &str,
        snapshots: &pm_nautilus::snapshot::SnapshotAssembler,
        now: i64,
    ) -> Result<()> {
        if !c.evaluation_recording_enabled {
            return Ok(());
        }
        let id = &snapshots.instruments.context.market_id;
        let Some(quote) = snapshots.evaluation_quote() else {
            return self.gap(r, run, id, now, "book_uninitialized");
        };
        let stale = now.saturating_sub(quote.timestamp_ns) > c.max_book_age_ms as i64 * 1_000_000;
        if !quote.complete || stale {
            self.gap(
                r,
                run,
                id,
                now,
                if stale {
                    "book_stale"
                } else {
                    "book_incomplete"
                },
            )?;
        } else {
            self.gaps.remove(id);
        }
        let interval = c.strategy_recording.evaluation_quote_interval_ms;
        let bucket = quote.timestamp_ns.div_euclid(interval as i64 * 1_000_000);
        if self.quote_buckets.get(id).is_none_or(|old| bucket > *old) {
            r.record_evaluation_quote(EvaluationQuoteRecord {
                schema_version: 1,
                kind: "evaluation_quote",
                run_id: run.into(),
                market_id: id.clone(),
                timestamp_ns: quote.timestamp_ns,
                bid: quote.bid,
                ask: quote.ask,
                complete: quote.complete && !stale,
                interval_ms: interval,
                audit_sequence: 0,
            })?;
            self.quote_buckets.insert(id.clone(), bucket);
        }
        Ok(())
    }
    pub fn retire(&mut self, id: &str) {
        self.quote_buckets.remove(id);
        self.gaps.remove(id);
    }
}

pub(super) fn record_decision(
    r: &Recorder,
    run: &str,
    sequence: u64,
    now: i64,
    context: DecisionContext,
    intents: Vec<TradeIntent>,
    reason: Option<&'static str>,
    enabled: bool,
    revision: u64,
    notification_bbo: Option<pm_nautilus::snapshot::NotificationBbo>,
) -> Result<()> {
    r.record_decision(DecisionRecord {
        schema_version: 1,
        kind: "decision",
        run_id: run.into(),
        decision_id: Some(format!("{run}:{sequence}")),
        evaluation_sequence: sequence,
        recorded_at_ns: pm_market_data::time::now_ns(),
        evaluation_started_ns: now,
        decision_completed_ns: pm_market_data::time::now_ns(),
        book_timestamp_ns: Some(context.market.book_timestamp_ns),
        book_age_ns: Some(context.market.book_age_ns),
        context,
        notification_bbo,
        intents,
        no_trade_reason: reason,
        submission_enabled: enabled,
        parameter_revision: revision,
        audit_sequence: None,
    })
}

pub(super) fn snapshot(
    c: &RuntimeConfig,
    session: Option<&super::session::Session>,
    market: &pm_contracts::MarketContext,
    now: i64,
) -> Result<pm_contracts::ExecutionSnapshot> {
    if let Some(session) = session {
        return session.snapshot(market, now);
    }
    Ok(pm_contracts::ExecutionSnapshot {
        timestamp_ns: now,
        market_id: market.market_id.clone(),
        yes_position_qty: 0.,
        no_position_qty: 0.,
        unpaired_max_cost: None,
        pending_yes_qty: 0.,
        pending_no_qty: 0.,
        rollback_yes_qty: 0.,
        rollback_no_qty: 0.,
        free_collateral: c.signal_collateral,
        opening_allowed: true,
        pending_close: false,
        pending_reduce_yes_qty: 0.,
        pending_reduce_no_qty: 0.,
    })
}

pub(super) fn record_final(
    r: &Recorder,
    run: &str,
    context: &pm_contracts::MarketContext,
    execution: pm_contracts::ExecutionSnapshot,
    now: i64,
    decisions: u64,
    candidates: u64,
) -> Result<()> {
    let metrics = || pm_nautilus::metrics::MetricsSnapshot {
        counters: BTreeMap::from([("decisions", decisions), ("candidates", candidates)]),
        durations: BTreeMap::new(),
    };
    r.flush_market(&context.market_id);
    r.record_market_final(crate::recording::MarketFinalRecord {
        schema_version: 2,
        kind: "market_final",
        run_id: run.into(),
        market_id: context.market_id.clone(),
        timestamp_ns: now,
        metrics: metrics(),
        execution,
        interval: crate::recording::MarketFinalInterval {
            start_ns: context.start_ns,
            end_ns: now,
            metrics: metrics(),
        },
        audit_sequence: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    fn rows(path: &std::path::Path) -> Vec<serde_json::Value> {
        BufReader::new(pm_archive::input::open(path).unwrap().reader)
            .lines()
            .map(|l| serde_json::from_str(&l.unwrap()).unwrap())
            .collect()
    }
    #[test]
    fn typed_sampling_keeps_bucket_last_signal_and_run_boundaries() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../pm-contracts/tests/fixtures/python_contracts.json"
        ))
        .unwrap();
        let mut context: DecisionContext =
            serde_json::from_value(fixture["DecisionContext"].clone()).unwrap();
        let intent: TradeIntent = serde_json::from_value(fixture["TradeIntent"].clone()).unwrap();
        context.market.expiry_ns = 2_000_000_000;
        let t = tempfile::tempdir().unwrap();
        let path = t.path().join("runtime.jsonl");
        let mut tail = pm_archive::input::Tail::new(Default::default());
        let mut delivered = Vec::<serde_json::Value>::new();
        for run in ["first", "second"] {
            let mut config = crate::config::StrategyRecordingConfig::default();
            config.enabled = true;
            config.sample_interval_ms = 100;
            config.segment_bytes = 512;
            let mut r = Recorder::start_with_config(&path, config).unwrap();
            for (i, time) in [1_010_000_000, 1_020_000_000, 2_000_000_000]
                .into_iter()
                .enumerate()
            {
                context.market.timestamp_ns = time;
                record_decision(
                    &r,
                    run,
                    i as u64,
                    time,
                    context.clone(),
                    vec![intent.clone()],
                    None,
                    false,
                    0,
                    None,
                )
                .unwrap();
            }
            r.flush_market(&context.market.market_id);
            r.close().unwrap();
            tail.poll(&path, usize::MAX, |line| {
                delivered.push(serde_json::from_slice(line)?);
                Ok(())
            })
            .unwrap();
            tail = pm_archive::input::Tail::new(tail.cursor.clone());
        }
        let audit = rows(&path);
        let eval = rows(&pm_archive::input::evaluation_path(&path));
        assert_eq!(
            audit.iter().filter(|r| r["kind"] == "order_signal").count(),
            6
        );
        assert_eq!(
            delivered
                .iter()
                .filter(|r| r["kind"] == "order_signal")
                .count(),
            6
        );
        assert_eq!(eval.iter().filter(|r| r["kind"] == "decision").count(), 2);
        for run in ["first", "second"] {
            let row = eval
                .iter()
                .find(|r| r["run_id"] == run && r["kind"] == "decision")
                .unwrap();
            assert_eq!(row["context"]["market"]["timestamp_ns"], 1_020_000_000);
            assert_eq!(row["intents"], json!([]));
        }
    }

    #[test]
    fn pricing_only_samples_never_replace_decisions_or_emit_orders() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("runtime.jsonl");
        let mut r = Recorder::start_with_config(
            &path,
            crate::config::StrategyRecordingConfig {
                enabled: true,
                sample_interval_ms: 100,
                ..Default::default()
            },
        )?;
        let mut c = super::super::common::context(0.5, 0.5);
        let t = 1_000_000_000;
        c.market.expiry_ns = t + 300_000_000;
        c.market.timestamp_ns = t;
        record_decision(&r, "r", 1, t, c.clone(), vec![], None, false, 0, None)?;
        // 定时试算先到，同一采样桶的真实行情稍晚才从队列中取出。
        for offset in [1, 3, 2, 300_000_000] {
            c.market.timestamp_ns = t + offset;
            r.record_pricing_only("r", &c.market, &c.pricing, "yes_book_invalid")?;
        }
        c.market.timestamp_ns = t + 100_000_000;
        record_decision(
            &r,
            "r",
            2,
            c.market.timestamp_ns,
            c.clone(),
            vec![],
            None,
            false,
            0,
            None,
        )?;
        let pending = r.health().evaluation.unwrap();
        assert_eq!((pending.diagnostic_dropped, pending.sampled_depth), (0, 1));
        assert_eq!(pending.sampled_coalesced, 2);
        // 上一桶已写出，迟到样本不能重新打开该桶。
        c.market.timestamp_ns = t + 4;
        r.record_pricing_only("r", &c.market, &c.pricing, "yes_book_invalid")?;
        assert_eq!(r.health().evaluation.unwrap().diagnostic_dropped, 1);
        c.market.timestamp_ns = t + 200_000_000;
        r.record_pricing_only("r", &c.market, &c.pricing, "yes_book_invalid")?;
        assert_eq!(r.health().evaluation.unwrap().sampled_depth, 1);
        r.flush_market(&c.market.market_id);
        let health = r.health().evaluation.unwrap();
        assert_eq!(health.decisions_seen, 2);
        assert_eq!(health.signals_accepted, 0);
        assert_eq!(health.sampled_depth, 0);
        r.close()?;
        let data = rows(&pm_archive::input::evaluation_path(&path));
        assert_eq!(data.len(), 4);
        assert_eq!(data.iter().filter(|w| w["kind"] == "decision").count(), 2);
        let price = data.iter().find(|w| w["kind"] == "pricing_only").unwrap();
        assert_eq!(price["context"]["market"]["timestamp_ns"], t + 3);
        assert_eq!(
            price["context"]["pricing"]["up_probability"],
            c.pricing.up_probability
        );
        assert!(price["context"]["market"].get("yes_bid").is_none());
        assert!(price.get("intents").is_none() && price.get("decision_id").is_none());
        assert_eq!(price["submission_enabled"], false);
        Ok(())
    }

    #[test]
    fn only_tail_v2_can_trade_synced_one_sided_books_and_never_a_gap() {
        use pm_market_data::sources::{order_book::OrderBooks, predict};
        let m: PredictMarket = serde_json::from_value(json!({"slug":"sample","market_id":"123","category_id":"456","start_ns":1_000_000_000i64,"expiry_ns":301_000_000_000i64,"yes_id":"yes","no_id":"no","price_feed_id":1,"symbol":"btcusdt","decimal_precision":2,"trading_enabled":true})).unwrap();
        for (bids, asks, expected) in [
            (
                json!([[0.99, 2], [0.91, 8]]),
                json!([]),
                Some((0.99, 0., 0., 0.01)),
            ),
            (
                json!([]),
                json!([[0.98, 2], [0.99, 8]]),
                Some((0., 0.98, 0.02, 0.)),
            ),
            (json!([]), json!([]), None),
        ] {
            for name in [pm_strategies::TAIL_V2, pm_strategies::SYMMETRIC_MAKER_V2] {
                let mut config: RuntimeConfig = serde_json::from_str(include_str!(
                    "../../../../../configs/predict-tail-v2.json"
                ))
                .unwrap();
                config.strategy_name = name.into();
                let mut snapshots = crate::pricing_sources::PricingAssembly::for_runtime(&config)
                    .assembler(
                        super::super::instruments::instrument_map(&m, 100., m.start_ns).unwrap(),
                    )
                    .unwrap();
                let t = 1_100_000_000;
                let spot = pm_market_data::sources::binance::parse(
                    r#"{"stream":"btcusdt@bookTicker","data":{"b":"100","a":"101","B":"1","A":"3"}}"#,
                    "t", t,
                ).unwrap().remove(0);
                assert!(snapshots.snapshot_for_pricing_only(t, false).is_none());
                snapshots.receive(spot.event).unwrap();
                let (without, why) = snapshots.snapshot_for_pricing_only(t, true).unwrap();
                assert_eq!(why, "yes_book_missing");
                assert_eq!(without.spot, 100.5);
                assert!(snapshots.snapshot(t).unwrap().is_none());
                assert!(snapshots.take_trigger());
                let text = json!({"type":"M","topic":"predictOrderbook/123","data":{"marketId":123,"version":1,"updateTimestampMs":1100,"bids":bids,"asks":asks}}).to_string();
                let predict::Message::Books(records) =
                    predict::parse_message(&text, std::slice::from_ref(&m), "t", t).unwrap()
                else {
                    panic!()
                };
                let mut books = OrderBooks::default();
                let mut clock = None;
                for record in records {
                    let update = books.process(&record.event).unwrap();
                    assert!(update.quotes.is_empty());
                    clock = clock.or(update.freshness);
                    snapshots.ingest(record.event).unwrap();
                }
                let mut clock = clock.unwrap();
                snapshots.ingest_book_freshness(clock.clone()).unwrap();
                let tick = snapshots.snapshot(t).unwrap();
                let tail = name == pm_strategies::TAIL_V2;
                let observed = snapshots.snapshot_for_pricing_only(t + 1, false);
                assert_eq!(observed.is_some(), tick.is_none());
                if let Some((p, why)) = observed {
                    assert_eq!(why, "yes_book_invalid");
                    assert_eq!(p.timestamp_ns, t + 1);
                    assert_eq!(p.spot_timestamp_ns, t);
                    assert_eq!((p.yes_bid, p.yes_ask, p.no_bid, p.no_ask), (0., 0., 0., 0.));
                    assert!(p.yes_bid_depth.is_none() && p.no_bid_depth.is_none());
                    assert!(
                        snapshots
                            .snapshot_for_pricing_only(m.expiry_ns, false)
                            .is_none()
                    );
                    snapshots.set_resolved(true);
                    assert!(snapshots.snapshot_for_pricing_only(t + 1, false).is_none());
                    snapshots.set_resolved(false);
                }
                assert_eq!(snapshots.take_trigger(), tail);
                // 迟到的整簿和互补 NO 不能再次触发定价。
                let older = text.replace("1100", "1099");
                let predict::Message::Books(late) =
                    predict::parse_message(&older, std::slice::from_ref(&m), "t", t + 1).unwrap()
                else {
                    panic!()
                };
                for record in late {
                    snapshots.receive(record.event).unwrap();
                }
                assert!(!snapshots.take_trigger());
                assert_eq!(
                    tick.as_ref()
                        .map(|q| (q.yes_bid, q.yes_ask, q.no_bid, q.no_ask)),
                    if tail { expected } else { None }
                );
                if let Some(market) = tick {
                    let depth = market.yes_bid_depth.or(market.no_bid_depth).unwrap();
                    assert_eq!(depth.quantity, 2.);
                    assert_eq!(
                        depth.next_price,
                        Some(if market.yes_bid > 0. { 0.91 } else { 0.01 })
                    );
                    let mut c = super::super::common::context(0.995, 0.995);
                    c.market = market;
                    c.pricing.market_id = m.market_id.clone();
                    c.execution.market_id = m.market_id.clone();
                    c.pricing.timestamp_ns = t;
                    c.execution.timestamp_ns = t;
                    let mut strategy = pm_strategies::create_strategy(name, None).unwrap();
                    let (orders, _) = super::super::observation::decide(&mut strategy, &c).unwrap();
                    assert_eq!(orders[0].post_only, c.market.yes_ask == 0.);
                    assert!(!snapshots.evaluation_quote().unwrap().complete);
                    assert!(snapshots.snapshot(t + 500_000_001).unwrap().is_none());

                    // 实盘先发布整簿，随后才收到这一帧的 BookFreshness。
                    let next = t + 620_000_000;
                    let newer = text.replace("1100", "1700");
                    let predict::Message::Books(batch) =
                        predict::parse_message(&newer, std::slice::from_ref(&m), "t", next)
                            .unwrap()
                    else {
                        panic!()
                    };
                    for record in batch {
                        snapshots.ingest(record.event).unwrap();
                    }
                    let fresh = snapshots.snapshot(next).unwrap().expect("newer book");
                    assert_eq!(fresh.book_timestamp_ns, next);
                    assert_eq!(fresh.book_age_ns, 20_000_000);
                    clock.valid = false;
                    clock.source_ns = t + 600_000_000;
                    clock.received_ns = next + 1;
                    snapshots.receive_book_freshness(clock).unwrap();
                    assert_eq!(
                        snapshots.market_data_unavailable_reason(next + 1),
                        Some("predict_book_unsynced")
                    );
                    let (p, reason) = snapshots
                        .snapshot_for_pricing_only(next + 1, false)
                        .unwrap();
                    assert_eq!(reason, "predict_book_unsynced");
                    assert_eq!((p.yes_bid, p.yes_ask), (0., 0.));
                }
            }
        }
    }

    #[test]
    fn quote_samples_are_real_and_missing_stale_books_report_gaps() {
        let m: PredictMarket = serde_json::from_value(json!({"slug":"sample","market_id":"123","category_id":"456","start_ns":1_000_000_000i64,"expiry_ns":301_000_000_000i64,"yes_id":"yes","no_id":"no","price_feed_id":1,"symbol":"btcusdt","decimal_precision":2,"trading_enabled":true})).unwrap();
        let mut config: RuntimeConfig = serde_json::from_value(json!({"venue":"predict","dataConfig":"unused","rvArtifact":"unused","pricingArtifact":"unused","modelKind":"har_fhs"})).unwrap();
        config.evaluation_recording_enabled = true;
        config.max_book_age_ms = 50;
        let mut snapshot = pm_nautilus::snapshot::SnapshotAssembler::with_book_policy(
            super::super::instruments::instrument_map(&m, 100., m.start_ns).unwrap(),
            config.snapshot_config(),
            pm_nautilus::market_quotes::BookQuotePolicy::ComplementFromSource("predict_public_bbo"),
        )
        .unwrap();
        let t = tempfile::tempdir().unwrap();
        let path = t.path().join("runtime.jsonl");
        let mut c = config.strategy_recording.clone();
        c.enabled = true;
        let mut r = Recorder::start_with_config(&path, c).unwrap();
        let mut public = PublicRecording::default();
        public
            .quote(&r, &config, "r", &snapshot, 1_000_000_000)
            .unwrap();
        for (ms, bids, asks) in [
            (1010, json!([[0.45, 2]]), json!([[0.46, 2]])),
            (1020, json!([]), json!([[0.46, 2]])),
            (1100, json!([[0.45, 2]]), json!([[0.46, 2]])),
        ] {
            let text=json!({"type":"M","topic":"predictOrderbook/123","data":{"marketId":123,"version":1,"updateTimestampMs":ms,"bids":bids,"asks":asks}}).to_string();
            let pm_market_data::sources::predict::Message::Books(records) =
                pm_market_data::sources::predict::parse_message(
                    &text,
                    std::slice::from_ref(&m),
                    "t",
                    ms * 1_000_000,
                )
                .unwrap()
            else {
                panic!()
            };
            for record in records {
                snapshot.ingest(record.event).unwrap();
            }
            snapshot
                .ingest_book_freshness(pm_contracts::BookFreshness {
                    instrument_id: m.yes_id.clone(),
                    received_ns: ms * 1_000_000,
                    source_ns: ms * 1_000_000,
                    valid: ms != 1020,
                })
                .unwrap();
            snapshot.advance(ms * 1_000_000).unwrap();
            public
                .quote(&r, &config, "r", &snapshot, ms * 1_000_000)
                .unwrap();
        }
        let received = 1_100_000_000;
        let spot = pm_market_data::sources::binance::parse(
            r#"{"stream":"btcusdt@bookTicker","data":{"b":"99","a":"101","B":"1","A":"3"}}"#,
            "t",
            received,
        )
        .unwrap()
        .remove(0);
        snapshot.receive(spot.event).unwrap();
        assert!(snapshot.take_trigger());
        let now = received + 30_000_000;
        let tick = snapshot.snapshot(now).unwrap().unwrap();
        assert!(snapshot.snapshot_for_pricing_only(now, false).is_none());
        assert_eq!(tick.timestamp_ns, received);
        let order = snapshot.snapshot_for_decision(now, true).unwrap().unwrap();
        assert!(!snapshot.take_trigger());
        assert_eq!(order.timestamp_ns, now);
        assert_eq!(order.book_timestamp_ns, tick.book_timestamp_ns);
        assert_eq!(order.spot_timestamp_ns, tick.spot_timestamp_ns);
        assert_eq!(tick.spot_obi, Some(-0.5));
        assert_eq!(order.spot_obi, tick.spot_obi);
        assert_eq!(order.book_age_ns, now - received);
        assert_eq!(order.spot_age_ns, now - received);
        assert!(
            snapshot
                .snapshot_for_decision(1_200_000_000, true)
                .unwrap()
                .is_none()
        );
        assert_eq!(snapshot.last_unavailable_reason, Some("predict_book_stale"));
        let (p, reason) = snapshot
            .snapshot_for_pricing_only(1_200_000_000, false)
            .unwrap();
        assert_eq!(reason, "predict_book_stale");
        assert_eq!((p.yes_bid, p.yes_ask), (0., 0.));
        assert_eq!(p.spot_age_ns, 100_000_000);
        assert!(
            snapshot
                .snapshot_for_pricing_only(received + snapshot.config.max_bbo_age_ns + 1, false)
                .is_none()
        );
        public
            .quote(&r, &config, "r", &snapshot, 1_200_000_000)
            .unwrap();
        r.close().unwrap();
        let rows = rows(&pm_archive::input::evaluation_path(&path));
        assert!(
            rows.iter().any(|r| r["kind"] == "evaluation_quote"
                && r["bid"] == 0.45
                && r["complete"] == true),
            "{rows:?}"
        );
        for reason in ["book_uninitialized", "book_incomplete", "book_stale"] {
            assert!(
                rows.iter().any(|r| r["reason"] == reason),
                "missing {reason}"
            );
        }
    }
}
