use crate::{NormalizedEvent, Result, factor_feed::FactorFeed, factor_sources::FactorSourcePlan};
use pm_contracts::{CanonicalEvent, factors::*};
use std::collections::BTreeMap;
#[derive(Default)]
pub(crate) struct FactorBars {
    feed: Option<FactorFeed>,
    states: BTreeMap<InputKey, (u64, bool, bool)>,
    recent: BTreeMap<InputKey, std::collections::VecDeque<FactorRecord>>,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn history_seed_is_one_batch_and_live_bar_keeps_the_same_epoch() {
        let feed = FactorFeed::default();
        let mut rx = feed.subscribe(2).unwrap();
        let key = InputKey {
            source: "binance".into(),
            instrument: "BTCUSDT.BINANCE".into(),
            kind: InputKind::Bar,
            period_ns: Some(1_000_000_000),
        };
        let mut bridge = FactorBars::default();
        bridge.bind(
            &FactorSourcePlan::new(vec![key.clone()]).unwrap(),
            feed.clone(),
        );
        rx.request_recovery(&key);
        let data: Vec<NormalizedEvent> = (0..4000)
            .map(|n| NormalizedEvent {
                event: CanonicalEvent::Bar(pm_contracts::BarEvent {
                    envelope: pm_contracts::EventEnvelope {
                        source: "binance".into(),
                        stream: "kline_1s".into(),
                        key: "btcusdt".into(),
                        event_id: n.to_string(),
                        kind: pm_contracts::EventKind::Bar,
                        ts_event_ns: n * 1_000_000_000_i64,
                        ts_init_ns: n * 1_000_000_000_i64,
                        server_time_source: "server".into(),
                        ingest_track: None,
                        source_sequence: None,
                        schema_version: 1,
                    },
                    instrument_id: "BTCUSDT.BINANCE".into(),
                    open_price: 84000.0,
                    volume: 1.0,
                    close_price: None,
                    high_price: None,
                    low_price: None,

                    range_sq: None,
                    trades: None,
                    taker_buy_volume: None,
                }),
                raw_payload: serde_json::Value::Null,
            })
            .collect();
        bridge.seed(&data).unwrap();
        let epoch = match rx.try_next().unwrap().as_ref() {
            FactorInput::Recovered { epoch, .. } => *epoch,
            other => panic!("{other:?}"),
        };
        match rx.try_next().unwrap().as_ref() {
            FactorInput::ReplaceRange {
                records, epoch: e, ..
            } => {
                assert_eq!(records.len(), 4000);
                assert_eq!(*e, epoch)
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(feed.overflows(), 0);
        bridge.deliver(&data[3999..]).unwrap();
        match rx.try_next().unwrap().as_ref() {
            FactorInput::Append(records) => assert_eq!(records[0].epoch, epoch),
            other => panic!("{other:?}"),
        }
        // REST 仍在下载时的实时尾部不能被历史替换删除。
        let mut live = data[3999].clone();
        if let CanonicalEvent::Bar(b) = &mut live.event {
            b.envelope.ts_event_ns += 1_000_000_000;
        }
        bridge.deliver(&[live]).unwrap();
        assert!(rx.try_next().is_some());
        bridge.seed(&data).unwrap();
        match rx.try_next().unwrap().as_ref() {
            FactorInput::ReplaceRange { records, .. } => {
                assert_eq!(records.len(), 4001);
                assert_eq!(records.last().unwrap().epoch, epoch);
            }
            other => panic!("{other:?}"),
        }
    }
}
impl FactorBars {
    pub fn bind(&mut self, plan: &FactorSourcePlan, feed: FactorFeed) {
        self.feed = Some(feed);
        self.recent.clear();
        self.states = plan
            .inputs
            .iter()
            .filter(|k| k.kind == InputKind::Bar)
            .map(|k| (k.clone(), (1, false, false)))
            .collect();
    }
    pub fn lost(&mut self, symbol: &str, reason: &str) -> Result<()> {
        let Some(feed) = &self.feed else {
            return Ok(());
        };
        for (key, (epoch, _, blocked)) in &mut self.states {
            if crate::sources::binance_factors::symbol(&key.instrument).eq_ignore_ascii_case(symbol)
            {
                self.recent.remove(key);
                *blocked = true;
                feed.publish(FactorInput::ContinuityLost {
                    key: key.clone(),
                    epoch: *epoch,
                    reason: reason.into(),
                })?;
            }
        }
        Ok(())
    }
    pub fn deliver(&mut self, ready: &[NormalizedEvent]) -> Result<()> {
        self.deliver_history(ready, false)
    }
    pub fn seed(&mut self, ready: &[NormalizedEvent]) -> Result<()> {
        self.deliver_history(ready, true)
    }
    fn deliver_history(&mut self, ready: &[NormalizedEvent], baseline: bool) -> Result<()> {
        let Some(feed) = &self.feed else {
            return Ok(());
        };
        for (key, (epoch, active, blocked)) in &mut self.states {
            let mut records = vec![];
            for r in ready {
                let CanonicalEvent::Bar(bar) = &r.event else {
                    continue;
                };
                if !crate::sources::binance_factors::symbol(&key.instrument)
                    .eq_ignore_ascii_case(&r.envelope().key)
                {
                    continue;
                }
                let mut bar = bar.clone();
                bar.envelope.source = key.source.clone();
                bar.instrument_id = key.instrument.clone();
                bar.envelope.event_id = format!("{}:{}", key.instrument, bar.envelope.ts_event_ns);
                let time = bar
                    .envelope
                    .ts_event_ns
                    .checked_add(key.period_ns.unwrap())
                    .ok_or_else(|| crate::Error::Invalid("Bar close overflow".into()))?;
                records.push(FactorRecord {
                    key: key.clone(),
                    event: CanonicalEvent::Bar(bar),
                    source_time_ns: time,
                    time_basis: TimeBasis::Server,
                    epoch: *epoch,
                    sequence: Some(time as u64),
                    bid_size: None,
                    ask_size: None,
                    book_batch: None,
                });
            }
            if records.is_empty() {
                continue;
            }
            let recent = self.recent.entry(key.clone()).or_default();
            if baseline {
                let end = records.last().unwrap().source_time_ns;
                records.extend(recent.iter().filter(|r| r.source_time_ns > end).cloned());
                crate::ensure(
                    records.windows(2).all(|p| {
                        p[1].source_time_ns - p[0].source_time_ns == key.period_ns.unwrap()
                    }),
                    "factor Bar warmup is discontinuous or overtaken by live tail buffer",
                )?;
            } else {
                for r in &records {
                    if recent
                        .back()
                        .is_some_and(|last| last.source_time_ns == r.source_time_ns)
                    {
                        recent.pop_back();
                    }
                    if recent
                        .back()
                        .is_none_or(|last| last.source_time_ns < r.source_time_ns)
                    {
                        recent.push_back(r.clone());
                    }
                }
                // shortcut: 预热只保留512秒实时尾部，下载超过此范围时拒绝基线，届时扩大缓冲。
                while recent.len() > 512 {
                    recent.pop_front();
                }
            }
            for r in &mut records {
                r.epoch = *epoch;
            }
            if feed.take_recovery_request(key) {
                *epoch += 1;
                *active = false;
                for r in &mut records {
                    r.epoch = *epoch;
                }
            }
            if !*active {
                feed.publish(FactorInput::Recovered {
                    key: key.clone(),
                    epoch: *epoch,
                    complete_from_ns: records[0].source_time_ns,
                })?;
                *active = true;
                *blocked = false;
            }
            if *blocked || baseline {
                feed.publish(FactorInput::ReplaceRange {
                    key: key.clone(),
                    from_ns: records[0].source_time_ns,
                    records,
                    epoch: *epoch,
                })?;
                *blocked = false;
            } else {
                for r in records {
                    feed.publish(FactorInput::Append(vec![r]))?;
                }
            }
        }
        Ok(())
    }
}
