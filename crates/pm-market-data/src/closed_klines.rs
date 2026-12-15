use crate::{
    LiveDataFeed, NormalizedEvent, Result,
    ingestion::{
        Ingestion, KLINE_CAPACITY, KLINE_TTL_NS, Lease, SourceBatch, SourceUnit, event_fields,
        validate_source_time,
    },
    sources::binance,
    time,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Notify, watch};

const PAGE_BARS: i64 = 1000;
#[derive(Default)]
struct State {
    last: Option<i64>,
    target: Option<i64>,
    pending: BTreeMap<i64, NormalizedEvent>,
    conflicts: BTreeSet<i64>,
    high_water: usize,
}
#[derive(Default)]
struct Symbol {
    state: Mutex<State>,
    wake: Notify,
}
#[derive(Clone)]
pub(crate) struct ClosedKlines {
    symbols: Arc<Mutex<HashMap<String, Arc<Symbol>>>>,
    pub(crate) factors: Arc<Mutex<crate::factor_bars::FactorBars>>,
}
impl ClosedKlines {
    pub(crate) fn new(seed: HashMap<String, i64>) -> Self {
        Self {
            factors: Default::default(),
            symbols: Arc::new(Mutex::new(
                seed.into_iter()
                    .map(|(key, last)| {
                        (
                            key.to_ascii_lowercase(),
                            Arc::new(Symbol {
                                state: Mutex::new(State {
                                    last: Some(last),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }),
                        )
                    })
                    .collect(),
            )),
        }
    }
    fn symbol(&self, symbol: &str) -> Arc<Symbol> {
        self.symbols
            .lock()
            .unwrap()
            .entry(symbol.to_ascii_lowercase())
            .or_default()
            .clone()
    }
    pub(crate) fn health(&self) -> serde_json::Value {
        let symbols = self.symbols.lock().unwrap();
        serde_json::Value::Array(
            symbols
                .iter()
                .map(|(symbol, state)| {
                    let s = state.state.lock().unwrap();
                    serde_json::json!({"symbol":symbol,"interval":"1s","last_contiguous_ms":s.last,
                "target_ms":s.target,"pending":s.pending.len(),"pending_high_water":s.high_water,
                "unresolved_conflicts":s.conflicts.len(),"capacity":KLINE_CAPACITY})
                })
                .collect(),
        )
    }
    pub(crate) async fn seed(&self, symbol: &str, open: i64) {
        let symbol = self.symbol(symbol);
        let mut s = symbol.state.lock().unwrap();
        s.last = Some(s.last.map_or(open, |last| last.max(open)));
        s.pending.retain(|t, _| *t > open);
        s.conflicts.retain(|t| *t > open);
        symbol.wake.notify_one();
    }
    /// WSS 和 REST 共用投递事务；这里只收集，连续发布只由每币 worker 执行。
    pub(crate) fn accept(
        &self,
        record: NormalizedEvent,
        ingestion: &Ingestion,
        lease: &Lease,
        feed: &LiveDataFeed,
        track: &str,
    ) -> Result<()> {
        let ts = record.envelope().ts_event_ns;
        let received = record.envelope().ts_init_ns;
        let rest = record.envelope().source == "binance_rest";
        if validate_source_time(ts, received).is_err()
            || ts % 1_000_000_000 != 0
            || (!rest && received.saturating_sub(ts) > KLINE_TTL_NS as i64)
        {
            ingestion.diagnose(lease, "invalid_or_expired_kline");
            return Ok(());
        }
        let symbol = self.symbol(&lease.key.asset);
        let open = ts / 1_000_000;
        let unit = SourceUnit::record(lease, &record)?;
        let mut overflow = false;
        let deliver = |a: &crate::ingestion::Admission| {
            let mut s = symbol.state.lock().unwrap();
            if !a.conflicts.is_empty() && s.last.is_some_and(|last| open <= last) {
                self.factors
                    .lock()
                    .unwrap()
                    .lost(&lease.key.asset, "committed Bar identity conflict")?;
                feed.capture_event(record.clone());
                return Err(crate::Error::Invalid(format!(
                    "已应用闭柱内容冲突，不能安全撤回: {open}"
                )));
            }
            if s.last.is_some_and(|last| open <= last) {
                return Ok(());
            }
            // 普通重复不再次投递；REST 可重建容量压力下已经释放的 pending。
            if a.accepted.is_empty() && a.conflicts.is_empty() && !rest {
                return Ok(());
            }
            s.target = Some(s.target.map_or(open, |t| t.max(open)));
            if !a.conflicts.is_empty() && !rest {
                if !s.pending.get(&open).is_some_and(|p| {
                    p.envelope().source == "binance_rest"
                        && event_fields(&p.event) == event_fields(&record.event)
                }) {
                    s.conflicts.insert(open);
                }
            } else {
                if !s.pending.contains_key(&open) && s.pending.len() >= KLINE_CAPACITY {
                    s.pending.clear();
                    s.conflicts.clear();
                    overflow = true;
                }
                if rest {
                    if !a.conflicts.is_empty() || !s.pending.contains_key(&open) {
                        s.pending.insert(open, record.clone());
                    }
                    s.conflicts.remove(&open);
                } else {
                    s.pending.entry(open).or_insert(record.clone());
                }
            }
            s.high_water = s.high_water.max(s.pending.len());
            if overflow || !s.conflicts.is_empty() || s.last.is_some_and(|last| open > last + 1000)
            {
                self.factors
                    .lock()
                    .unwrap()
                    .lost(&lease.key.asset, "Bar continuity gap or pending conflict")?;
            }
            symbol.wake.notify_one();
            Ok(())
        };
        let batch = SourceBatch { units: vec![unit] };
        let a = if rest {
            ingestion.ingest_verified(batch, track, deliver)
        } else {
            ingestion.ingest(batch, track, deliver)
        }?;
        if !a.conflicts.is_empty() {
            ingestion.diagnose(
                lease,
                if rest {
                    "backfill_conflict_verified"
                } else {
                    "pending_conflict_paused"
                },
            );
            // 冲突原文是诊断，不作为第二条有效 bar。
            feed.capture_metadata(crate::MetadataRecord {
                source: record.envelope().source.clone(),
                stream: "kline_identity_conflict".into(),
                key: lease.key.asset.clone(),
                event_id: format!(
                    "kline_conflict:{}:{}",
                    record.envelope().event_id,
                    record.envelope().ts_init_ns
                ),
                ts_event_ns: ts,
                ts_init_ns: received,
                server_time_source: record.envelope().server_time_source.clone(),
                ingest_track: Some(track.into()),
                payload: record.raw_payload,
            });
        }
        if overflow {
            ingestion.diagnose(lease, "pending_capacity_recovery");
        }
        Ok(())
    }

    pub(crate) async fn run(
        self,
        symbol: String,
        http: reqwest::Client,
        rest: String,
        feed: LiveDataFeed,
        mut stop: watch::Receiver<bool>,
        ingestion: Ingestion,
        lease: Lease,
    ) -> Result<()> {
        let state = self.symbol(&symbol);
        let mut tick = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(1),
            Duration::from_secs(1),
        );
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut retry_at = tokio::time::Instant::now();
        let mut backoff = Duration::from_millis(250);
        loop {
            tokio::select! {
                _=stop.changed()=>break,
                _=state.wake.notified()=>{},
                _=tick.tick()=>{
                    let mut s=state.state.lock().unwrap();
                    let end=(time::now_ns()/1_000_000-1000)/1000*1000;
                    if s.last.is_some_and(|last|end-last>=5000) {
                        s.target=Some(s.target.map_or(end,|t|t.max(end)));
                    }
                }
            }
            loop {
                if *stop.borrow() {
                    return Ok(());
                }
                let (ready, plan) = {
                    let mut s = state.state.lock().unwrap();
                    let ready = s.drain();
                    (ready, s.recovery_page())
                };
                // 不持有接入或处理锁；REST 等待不阻塞 WSS 投递。
                self.factors.lock().unwrap().deliver(&ready)?;
                publish_contiguous(&feed, ready);
                let Some((start, end)) = plan else { break };
                if tokio::time::Instant::now() < retry_at {
                    break;
                }
                ingestion.diagnose(&lease, "backfill_started");
                let fetched = tokio::select! {
                    _=stop.changed()=>return Ok(()),
                    result=tokio::time::timeout(Duration::from_secs(10),binance::backfill(&http,&rest,&symbol,start,end))=>result,
                };
                match fetched {
                    Ok(Ok(records)) => {
                        for record in records {
                            self.accept(record, &ingestion, &lease, &feed, "rest_backfill")?;
                        }
                        ingestion.diagnose(&lease, "backfill_succeeded");
                        backoff = Duration::from_millis(250);
                        retry_at = tokio::time::Instant::now();
                    }
                    Ok(Err(error)) if !retryable(&error) => return Err(error),
                    error => {
                        ingestion.diagnose(&lease, "backfill_retry");
                        tracing::warn!(%symbol,?error,?backoff,"kline gap retained; retrying");
                        retry_at = tokio::time::Instant::now() + backoff;
                        backoff = (backoff * 2).min(Duration::from_secs(8));
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}
impl State {
    fn drain(&mut self) -> Vec<NormalizedEvent> {
        let mut ready = Vec::new();
        loop {
            let next = match self.last {
                Some(last) => last + 1000,
                None => match self.pending.first_key_value() {
                    Some((t, _)) => *t,
                    None => break,
                },
            };
            if self.conflicts.contains(&next) {
                break;
            }
            let Some(record) = self.pending.remove(&next) else {
                break;
            };
            self.last = Some(next);
            ready.push(record);
        }
        ready
    }
    fn recovery_page(&self) -> Option<(i64, i64)> {
        let start = self
            .last
            .map(|t| t + 1000)
            .or_else(|| self.conflicts.first().copied())?;
        let target = self.target?;
        if start > target {
            return None;
        }
        let end = if self.conflicts.contains(&start) {
            start
        } else {
            self.pending
                .range(start..)
                .next()
                .map_or(target, |(t, _)| (*t - 1000).min(target))
        };
        (end >= start).then_some((start, end.min(start + (PAGE_BARS - 1) * 1000)))
    }
}
fn retryable(error: &crate::Error) -> bool {
    match error {
        crate::Error::Http(_) => true,
        crate::Error::Invalid(message) => matches!(
            message.as_str(),
            "empty kline backfill" | "kline backfill made no progress" | "kline backfill has gaps"
        ),
        _ => false,
    }
}
fn publish_contiguous(feed: &LiveDataFeed, records: Vec<NormalizedEvent>) {
    let mut group = Vec::new();
    for record in records {
        if group.last().is_some_and(|last: &NormalizedEvent| {
            last.envelope().source != record.envelope().source
        }) {
            publish_group(feed, std::mem::take(&mut group));
        }
        group.push(record);
    }
    publish_group(feed, group);
}
fn publish_group(feed: &LiveDataFeed, mut records: Vec<NormalizedEvent>) {
    if records.is_empty() {
        return;
    }
    if records.len() == 1 && records[0].envelope().source != "binance_rest" {
        feed.publish_ready(records.pop().unwrap());
    } else {
        feed.publish_batch_ready(records);
    }
}
#[cfg(test)]
#[path = "../tests/unit/closed_klines.rs"]
mod tests;
