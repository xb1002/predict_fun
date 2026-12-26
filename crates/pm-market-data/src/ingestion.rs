//! 单调时钟下的分区接入；只识别与交付，不推进行情应用水位。
use crate::{Result, ensure};
use rapidhash::fast::RandomState;
use serde::Serialize;
use std::{
    collections::{HashMap, VecDeque},
    hash::{BuildHasher, Hash},
    sync::{Arc, Mutex},
    time::Instant,
};

pub const ORDINARY_CAPACITY: usize = 50_000;
pub const KLINE_CAPACITY: usize = 10_000;
pub const ORDINARY_TTL_NS: u64 = 30_000_000_000;
pub const KLINE_TTL_NS: u64 = 7_200_000_000_000;
pub const CLEANUP_BUDGET: usize = 64;
pub const CLEANUP_INTERVAL_MS: u64 = 10;

#[derive(Clone, Debug, Hash, PartialEq, Eq, Serialize)]
pub struct PartitionKey {
    pub source: String,
    pub stream: String,
    pub asset: String,
    pub market: String,
    pub token: String,
}
impl PartitionKey {
    pub fn new(source: &str, stream: &str, asset: &str, market: &str, token: &str) -> Self {
        Self {
            source: source.into(),
            stream: stream.into(),
            asset: asset.into(),
            market: market.into(),
            token: token.into(),
        }
    }
    pub fn kline(symbol: &str, interval: &str) -> Self {
        Self::new("binance", "closed_kline", symbol, "", interval)
    }
}

/// 仅转换选中的协议字段；不序列化 JSON，不使用加密摘要作为内存身份。
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub enum Field {
    Text(String),
    Int(i64),
    UInt(u64),
    Number(u64),
    Bool(bool),
    Null,
    Array(Vec<Field>),
    Object(Vec<(String, Field)>),
}
impl From<&serde_json::Value> for Field {
    fn from(v: &serde_json::Value) -> Self {
        use serde_json::Value;
        match v {
            Value::Null => Self::Null,
            Value::Bool(v) => Self::Bool(*v),
            Value::String(v) => Self::Text(v.clone()),
            Value::Number(v) => v
                .as_i64()
                .map(Self::Int)
                .or_else(|| v.as_u64().map(Self::UInt))
                .unwrap_or_else(|| Self::Number(v.as_f64().unwrap().to_bits())),
            Value::Array(v) => Self::Array(v.iter().map(Self::from).collect()),
            Value::Object(v) => {
                let mut fields: Vec<_> =
                    v.iter().map(|(k, v)| (k.clone(), Self::from(v))).collect();
                fields.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                Self::Object(fields)
            }
        }
    }
}
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub enum EventKey {
    Timestamp(i64),
    Sequence(u64),
    Kline(i64),
    Observation(i64, u64),
    Fields(Vec<Field>),
}

#[derive(Clone, Debug)]
pub struct Lease {
    pub key: PartitionKey,
    pub generation: u64,
}

#[derive(Clone, Debug)]
pub struct SourceUnit {
    pub lease: Lease,
    pub key: EventKey,
    pub content: Vec<Field>,
}
impl SourceUnit {
    pub fn record(lease: &Lease, record: &crate::NormalizedEvent) -> Result<Self> {
        use pm_contracts::CanonicalEvent;
        let e = record.envelope();
        let content = event_fields(&record.event);
        let key = match &record.event {
            CanonicalEvent::Bar(_) => EventKey::Kline(e.ts_event_ns),
            CanonicalEvent::Quote(_) if e.source == "binance" => EventKey::Sequence(
                e.source_sequence
                    .as_deref()
                    .and_then(|u| u.parse().ok())
                    .ok_or_else(|| {
                        crate::Error::Invalid("Binance bookTicker requires update id u".into())
                    })?,
            ),
            CanonicalEvent::OraclePrice(p) => {
                EventKey::Observation(e.ts_event_ns, p.price.to_bits())
            }
            CanonicalEvent::OrderBookSnapshot(_) if e.source == "predict_public" => {
                EventKey::Timestamp(e.ts_event_ns)
            }
            _ => {
                let mut fields = vec![Field::Text(e.stream.clone()), Field::Int(e.ts_event_ns)];
                if matches!(&record.event, CanonicalEvent::OrderBookSnapshot(book) if book.sequence.is_some())
                {
                    fields.push(Field::Text(e.source_sequence.clone().unwrap_or_default()));
                }
                fields.extend(content.clone());
                EventKey::Fields(fields)
            }
        };
        Ok(Self {
            lease: lease.clone(),
            key,
            content,
        })
    }
    pub fn book_batch(lease: &Lease, records: &[crate::NormalizedEvent]) -> Result<Self> {
        ensure(!records.is_empty(), "empty source unit")?;
        let mut u = Self::record(lease, &records[0])?;
        if records.len() > 1 {
            let fields = records
                .iter()
                .map(|r| Field::Array(event_fields(&r.event)))
                .collect::<Vec<_>>();
            u.key = EventKey::Fields(vec![
                Field::Text(records[0].envelope().stream.clone()),
                Field::Int(records[0].envelope().ts_event_ns),
                Field::Array(fields.clone()),
            ]);
            u.content = fields;
        }
        Ok(u)
    }
}
fn number_bits(value: f64) -> u64 {
    if value == 0.0 { 0 } else { value.to_bits() }
}

pub fn event_fields(event: &pm_contracts::CanonicalEvent) -> Vec<Field> {
    use pm_contracts::CanonicalEvent::*;
    let n = |v: f64| Field::Number(number_bits(v));
    let optional = |v: Option<f64>| v.map_or(Field::Null, n);
    match event {
        Quote(e) => vec![n(e.bid), n(e.ask)],
        Bar(e) => vec![
            n(e.open_price),
            optional(e.high_price),
            optional(e.low_price),
            optional(e.close_price),
            n(e.volume),
        ],
        OraclePrice(e) => vec![n(e.price)],
        // 每侧按固定的价格、数量对顺序存放，保留买卖边界，避免每档单独分配。
        OrderBookSnapshot(e) => vec![
            Field::Array(
                e.bids
                    .iter()
                    .flat_map(|v| [n(v.price), n(v.quantity)])
                    .collect(),
            ),
            Field::Array(
                e.asks
                    .iter()
                    .flat_map(|v| [n(v.price), n(v.quantity)])
                    .collect(),
            ),
        ],
        OrderBookDelta(e) => vec![
            Field::Text(e.envelope.source_sequence.clone().unwrap_or_default()),
            Field::Bool(e.side == pm_contracts::OrderSide::Buy),
            n(e.price),
            n(e.quantity),
        ],
        Trade(e) => vec![
            Field::Text(e.envelope.source_sequence.clone().unwrap_or_default()),
            Field::Bool(e.aggressor_side == pm_contracts::OrderSide::Buy),
            n(e.price),
            n(e.quantity),
        ],
        MarketResolved(e) => vec![
            Field::Text(e.market_id.clone()),
            Field::Bool(e.winning_outcome == pm_contracts::Outcome::Yes),
        ],
    }
}

/// 原报文的原子处理边界。索引让适配器保留原 payload、时间及 canonical 身份。
pub struct SourceBatch {
    pub units: Vec<SourceUnit>,
}

#[derive(Clone, Debug)]
pub enum TrackEvent {
    Connected(u64),
    Disconnected,
    Snapshot(u64),
}

struct Entry<C> {
    deadline: u64,
    slot: usize,
    content: C,
}
struct Node<K> {
    key: Option<K>,
    prev: Option<usize>,
    next: Option<usize>,
}

/// 可 O(1) 删除/重新登记的 FIFO，避免过期同键产生无界的旧队列节点。
pub struct Window<K, C, H = RandomState> {
    entries: HashMap<K, Entry<C>, H>,
    nodes: Vec<Node<K>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
    ttl: u64,
    capacity: usize,
}
impl<K: Eq + Hash + Clone, C: PartialEq> Window<K, C> {
    pub fn new(ttl: u64, capacity: usize) -> Self {
        Self::with_hasher(ttl, capacity, RandomState::default())
    }
}
impl<K: Eq + Hash + Clone, C: PartialEq, H: BuildHasher> Window<K, C, H> {
    pub fn with_hasher(ttl: u64, capacity: usize, hasher: H) -> Self {
        assert!(ttl > 0 && capacity > 0);
        Self {
            entries: HashMap::with_hasher(hasher),
            nodes: vec![],
            free: vec![],
            head: None,
            tail: None,
            ttl,
            capacity,
        }
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn clear(&mut self) {
        self.entries.clear();
        self.nodes.clear();
        self.free.clear();
        self.head = None;
        self.tail = None;
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn allocated_capacity(&self) -> usize {
        self.entries.capacity()
    }
    pub fn queue_len(&self) -> usize {
        self.nodes.len() - self.free.len()
    }
    pub fn contains(&self, key: &K, now: u64) -> bool {
        self.entries.get(key).is_some_and(|e| e.deadline > now)
    }
    fn remove(&mut self, key: &K) {
        let Some(entry) = self.entries.remove(key) else {
            return;
        };
        let Node { prev, next, .. } = self.nodes[entry.slot];
        if let Some(p) = prev {
            self.nodes[p].next = next;
        } else {
            self.head = next;
        }
        if let Some(n) = next {
            self.nodes[n].prev = prev;
        } else {
            self.tail = prev;
        }
        self.nodes[entry.slot].key = None;
        self.free.push(entry.slot);
    }
    pub fn cleanup(&mut self, now: u64, budget: usize) -> usize {
        let mut removed = 0;
        while removed < budget {
            let Some(head) = self.head else { break };
            let key = self.nodes[head].key.as_ref().unwrap();
            if self.entries[key].deadline > now {
                break;
            }
            let key = key.clone();
            self.remove(&key);
            removed += 1;
        }
        removed
    }
    fn seen(&self, key: &K, content: &C, now: u64) -> Option<bool> {
        self.entries
            .get(key)
            .filter(|e| e.deadline > now)
            .map(|e| &e.content == content)
    }
    fn will_evict_live(&self, key: &K, now: u64) -> bool {
        !self.entries.contains_key(key)
            && self.len() == self.capacity
            && self
                .head
                .is_some_and(|h| self.entries[self.nodes[h].key.as_ref().unwrap()].deadline > now)
    }
    pub fn insert(&mut self, key: K, content: C, now: u64) -> bool {
        self.remove(&key);
        let mut coverage_lost = false;
        if self.len() == self.capacity {
            let key = self.nodes[self.head.unwrap()].key.as_ref().unwrap().clone();
            coverage_lost = self.entries[&key].deadline > now;
            self.remove(&key);
        }
        let slot = self.free.pop().unwrap_or_else(|| {
            self.nodes.push(Node {
                key: None,
                prev: None,
                next: None,
            });
            self.nodes.len() - 1
        });
        self.nodes[slot] = Node {
            key: Some(key.clone()),
            prev: self.tail,
            next: None,
        };
        if let Some(t) = self.tail {
            self.nodes[t].next = Some(slot);
        } else {
            self.head = Some(slot);
        }
        self.tail = Some(slot);
        self.entries.insert(
            key,
            Entry {
                deadline: now.saturating_add(self.ttl),
                slot,
                content,
            },
        );
        coverage_lost
    }
}

#[derive(Clone, Default, Serialize)]
pub struct Metrics {
    pub generation: u64,
    pub capacity: usize,
    pub ttl_ns: u64,
    pub allocated_capacity: usize,
    pub queue_keys: usize,
    pub received: u64,
    pub accepted: u64,
    pub duplicate: u64,
    pub conflict: u64,
    pub delivery_failed: u64,
    pub dedup_coverage_lost: u64,
    pub keys: usize,
    pub high_water: usize,
    pub diagnostics: HashMap<String, u64>,
    pub tracks: HashMap<String, u64>,
}
// 整窗释放可能析构十万条记录，代际切换仍须同步完成。
fn release_window(window: Window<EventKey, Vec<Field>>) {
    if window.len() > CLEANUP_BUDGET
        && let Ok(runtime) = tokio::runtime::Handle::try_current()
    {
        runtime.spawn_blocking(move || drop(window));
    }
}

struct Partition {
    generation: u64,
    window: Window<EventKey, Vec<Field>>,
    metrics: Metrics,
}
#[derive(Default)]
struct State {
    partitions: HashMap<PartitionKey, Partition, RandomState>,
    cleanup: VecDeque<PartitionKey>,
    generation: u64,
}
#[derive(Clone)]
pub struct Ingestion {
    state: Arc<Mutex<State>>,
    origin: Instant,
}
impl Default for Ingestion {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
            origin: Instant::now(),
        }
    }
}
#[derive(Default, Debug)]
pub struct Admission {
    pub accepted: Vec<usize>,
    pub conflicts: Vec<usize>,
    pub coverage_lost: Vec<usize>,
}
impl Ingestion {
    pub fn now(&self) -> u64 {
        self.origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }
    pub async fn run_cleanup(self, mut stop: tokio::sync::watch::Receiver<bool>) -> Result<()> {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(CLEANUP_INTERVAL_MS));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { _=stop.changed()=>break, _=tick.tick()=>{ self.cleanup(); } }
        }
        Ok(())
    }
    pub fn register(&self, key: PartitionKey) -> Lease {
        let (ttl, capacity) = match (key.source.as_str(), key.stream.as_str()) {
            (_, "closed_kline") => (KLINE_TTL_NS, KLINE_CAPACITY),
            _ => (ORDINARY_TTL_NS, ORDINARY_CAPACITY),
        };
        self.register_with_bounds(key, ttl, capacity)
    }
    pub fn register_with_bounds(&self, key: PartitionKey, ttl: u64, capacity: usize) -> Lease {
        let mut s = self.state.lock().unwrap();
        if let Some(p) = s.partitions.get(&key) {
            return Lease {
                key,
                generation: p.generation,
            };
        }
        s.generation = s
            .generation
            .checked_add(1)
            .expect("subscription generation exhausted");
        let generation = s.generation;
        s.cleanup.push_back(key.clone());
        s.partitions.insert(
            key.clone(),
            Partition {
                generation,
                window: Window::new(ttl, capacity),
                metrics: Metrics::default(),
            },
        );
        Lease { key, generation }
    }
    pub fn retire(&self, lease: &Lease) {
        let mut s = self.state.lock().unwrap();
        if s.partitions
            .get(&lease.key)
            .is_some_and(|p| p.generation == lease.generation)
        {
            let retired = s.partitions.remove(&lease.key).unwrap();
            s.cleanup.retain(|k| k != &lease.key);
            drop(s);
            release_window(retired.window);
        }
    }

    pub fn cleanup(&self) -> usize {
        self.cleanup_at(self.now())
    }
    pub fn cleanup_at(&self, now: u64) -> usize {
        let mut s = self.state.lock().unwrap();
        let Some(key) = s.cleanup.pop_front() else {
            return 0;
        };
        let removed = s
            .partitions
            .get_mut(&key)
            .map_or(0, |p| p.window.cleanup(now, CLEANUP_BUDGET));
        s.cleanup.push_back(key);
        removed
    }
    pub fn diagnose(&self, lease: &Lease, name: &str) {
        if let Some(p) = self
            .state
            .lock()
            .unwrap()
            .partitions
            .get_mut(&lease.key)
            .filter(|p| p.generation == lease.generation)
        {
            *p.metrics.diagnostics.entry(name.into()).or_default() += 1;
            tracing::debug!(source=%lease.key.source, partition=?lease.key, generation=lease.generation, reason=name, "market data diagnostic");
        }
    }
    pub fn metrics(&self) -> Vec<(PartitionKey, Metrics)> {
        self.state
            .lock()
            .unwrap()
            .partitions
            .iter()
            .map(|(k, p)| {
                let mut m = p.metrics.clone();
                m.keys = p.window.len();
                m.generation = p.generation;
                m.capacity = p.window.capacity;
                m.ttl_ns = p.window.ttl;
                m.allocated_capacity = p.window.allocated_capacity();
                m.queue_keys = p.window.queue_len();
                (k.clone(), m)
            })
            .collect()
    }
    pub fn ingest(
        &self,
        batch: SourceBatch,
        track: &str,
        deliver: impl FnOnce(&Admission) -> Result<()>,
    ) -> Result<Admission> {
        self.ingest_at(batch, track, self.now(), deliver)
    }
    pub fn ingest_at(
        &self,
        batch: SourceBatch,
        track: &str,
        now: u64,
        deliver: impl FnOnce(&Admission) -> Result<()>,
    ) -> Result<Admission> {
        self.ingest_inner(batch, track, now, false, deliver)
    }
    pub(crate) fn ingest_verified(
        &self,
        batch: SourceBatch,
        track: &str,
        deliver: impl FnOnce(&Admission) -> Result<()>,
    ) -> Result<Admission> {
        self.ingest_inner(batch, track, self.now(), true, deliver)
    }
    fn ingest_inner(
        &self,
        mut batch: SourceBatch,
        track: &str,
        now: u64,
        verified: bool,
        deliver: impl FnOnce(&Admission) -> Result<()>,
    ) -> Result<Admission> {
        ensure(
            batch
                .units
                .iter()
                .enumerate()
                .all(|(i, u)| !batch.units[..i].iter().any(|v| v.lease.key == u.lease.key)),
            "one atomic source unit per partition required",
        )?;
        let mut s = self.state.lock().unwrap();
        let mut admission = Admission::default();
        for (i, u) in batch.units.iter().enumerate() {
            let Some(p) = s
                .partitions
                .get_mut(&u.lease.key)
                .filter(|p| p.generation == u.lease.generation)
            else {
                continue;
            };
            p.metrics.received += 1;
            *p.metrics.tracks.entry(track.into()).or_default() += 1;
            // 一批最多清理一次；独立于来源时间和业务水位。
            if !batch.units[..i].iter().any(|v| v.lease.key == u.lease.key) {
                p.window.cleanup(now, CLEANUP_BUDGET);
            }
            let previous = batch.units[..i]
                .iter()
                .position(|v| v.lease.key == u.lease.key && v.key == u.key);
            let seen = previous
                .map(|j| batch.units[j].content == u.content)
                .or_else(|| p.window.seen(&u.key, &u.content, now));
            match seen {
                Some(true) => p.metrics.duplicate += 1,
                Some(false) => {
                    p.metrics.conflict += 1;
                    admission.conflicts.push(i);
                }
                None => {
                    if p.window.will_evict_live(&u.key, now) {
                        admission.coverage_lost.push(i);
                    }
                    admission.accepted.push(i);
                }
            }
        }
        if let Err(error) = deliver(&admission) {
            for &i in &admission.accepted {
                s.partitions
                    .get_mut(&batch.units[i].lease.key)
                    .unwrap()
                    .metrics
                    .delivery_failed += 1;
            }
            return Err(error);
        }
        for &i in &admission.accepted {
            let u = &mut batch.units[i];
            let p = s.partitions.get_mut(&u.lease.key).unwrap();
            if p.window
                .insert(u.key.clone(), std::mem::take(&mut u.content), now)
            {
                p.metrics.dedup_coverage_lost += 1;
            }
            p.metrics.accepted += 1;
            p.metrics.high_water = p.metrics.high_water.max(p.window.len());
        }
        if verified {
            for &i in &admission.conflicts {
                let u = &mut batch.units[i];
                if let Some(entry) = s
                    .partitions
                    .get_mut(&u.lease.key)
                    .unwrap()
                    .window
                    .entries
                    .get_mut(&u.key)
                {
                    entry.content = std::mem::take(&mut u.content);
                }
            }
        }
        Ok(admission)
    }
}

pub fn validate_source_time(source: i64, received: i64) -> Result<()> {
    ensure(
        source > 0 && source <= received.saturating_add(5_000_000_000),
        "untrusted or future source timestamp",
    )
}
