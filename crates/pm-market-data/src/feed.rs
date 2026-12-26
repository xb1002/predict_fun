use crate::capture::CaptureSender;
use crate::{CaptureRecord, MetadataRecord, NormalizedEvent, Result, ensure};
use pm_contracts::{BookFreshness, CanonicalEvent, DataFeed};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::mpsc;

/// 保留直接调用 feed 和 metadata 的兼容接口；生产来源在接入层完成去重。
pub struct TtlDeduplicator {
    window: crate::ingestion::Window<String, ()>,
}
impl Default for TtlDeduplicator {
    fn default() -> Self {
        Self::new(
            crate::ingestion::ORDINARY_TTL_NS as i64,
            crate::ingestion::ORDINARY_CAPACITY,
        )
        .unwrap()
    }
}
impl TtlDeduplicator {
    pub fn new(ttl_ns: i64, max_entries: usize) -> Result<Self> {
        ensure(ttl_ns > 0 && max_entries > 0, "invalid dedupe bounds")?;
        Ok(Self {
            window: crate::ingestion::Window::new(ttl_ns as u64, max_entries),
        })
    }
    pub fn accept(&mut self, id: &str, now: i64) -> bool {
        let now = now.max(0) as u64;
        self.window.cleanup(now, crate::ingestion::CLEANUP_BUDGET);
        let key = id.to_owned();
        if self.window.contains(&key, now) {
            return false;
        }
        self.window.insert(key, (), now);
        true
    }
    pub fn clear(&mut self) {
        // clear 保留公开行为，按原 bounds 重新构建空窗口。
        self.window.clear();
    }
}
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct FeedMetrics {
    pub received: u64,
    pub accepted: u64,
    pub duplicates: u64,
    pub subscriber_dropped: u64,
    pub capture_dropped: u64,
    pub capture_submitted: u64,
    pub capture_written: u64,
    pub capture_durable: u64,
    pub capture_queue_depth: u64,
    pub capture_queue_high_water: u64,
    pub capture_max_queue_wait_ns: u64,
    pub capture_errors: u64,
    pub tracks: HashMap<String, (u64, u64)>,
    pub sources: HashMap<String, u64>,
}
type Callback = Arc<dyn Fn(&CanonicalEvent) + Send + Sync>;
type BatchCallback = Arc<dyn Fn(&[CanonicalEvent]) + Send + Sync>;
type BookCallback = Arc<dyn Fn(&BookFreshness) + Send + Sync>;
#[derive(Default)]
struct State {
    compatibility: HashMap<(String, String, String), TtlDeduplicator, rapidhash::fast::RandomState>,
    metadata_dedupe: TtlDeduplicator,
    subscribers: Vec<mpsc::Sender<CanonicalEvent>>,
    callbacks: HashMap<u64, Callback>,
    batch_callbacks: HashMap<u64, BatchCallback>,
    book_callbacks: HashMap<u64, BookCallback>,
    next_callback: u64,
    metrics: FeedMetrics,
}
#[derive(Clone)]
pub struct LiveDataFeed {
    state: Arc<Mutex<State>>,
    dispatch: Arc<Mutex<()>>,
    capacity: usize,
    capture: Option<CaptureSender>,
    origin: Instant,
}
impl LiveDataFeed {
    pub fn new(subscriber_capacity: usize, capture: Option<CaptureSender>) -> Result<Self> {
        ensure(
            subscriber_capacity > 0,
            "subscriber capacity must be positive",
        )?;
        Ok(Self {
            state: Arc::new(Mutex::new(State::default())),
            dispatch: Arc::new(Mutex::new(())),
            capacity: subscriber_capacity,
            capture,
            origin: Instant::now(),
        })
    }
    pub fn subscribe(&self) -> FeedReceiver {
        let (tx, rx) = mpsc::channel(self.capacity);
        self.state.lock().unwrap().subscribers.push(tx);
        FeedReceiver { receiver: rx }
    }
    pub fn subscribe_callback(
        &self,
        callback: impl Fn(&CanonicalEvent) + Send + Sync + 'static,
    ) -> u64 {
        let mut s = self.state.lock().unwrap();
        let id = s.next_callback;
        s.next_callback += 1;
        s.callbacks.insert(id, Arc::new(callback));
        id
    }
    /// 原子注册同一消费者的三类回调，批次不能落在注册 batch 与 single 的间隙中。
    pub fn subscribe_callbacks(
        &self,
        single: impl Fn(&CanonicalEvent) + Send + Sync + 'static,
        batch: impl Fn(&[CanonicalEvent]) + Send + Sync + 'static,
        book: impl Fn(&BookFreshness) + Send + Sync + 'static,
    ) -> (u64, u64, u64) {
        let _dispatch = self.dispatch.lock().unwrap();
        (
            self.subscribe_callback(single),
            self.subscribe_batch_callback(batch),
            self.subscribe_book_callback(book),
        )
    }
    pub fn subscribe_batch_callback(
        &self,
        callback: impl Fn(&[CanonicalEvent]) + Send + Sync + 'static,
    ) -> u64 {
        let mut s = self.state.lock().unwrap();
        let id = s.next_callback;
        s.next_callback += 1;
        s.batch_callbacks.insert(id, Arc::new(callback));
        id
    }
    pub fn unsubscribe_callback(&self, id: u64) {
        let mut s = self.state.lock().unwrap();
        s.callbacks.remove(&id);
        s.batch_callbacks.remove(&id);
        s.book_callbacks.remove(&id);
    }
    /// 仅通知重建后的有效盘口时钟，不重复采集原始数据。
    pub fn subscribe_book_callback(
        &self,
        callback: impl Fn(&BookFreshness) + Send + Sync + 'static,
    ) -> u64 {
        let mut s = self.state.lock().unwrap();
        let id = s.next_callback;
        s.next_callback += 1;
        s.book_callbacks.insert(id, Arc::new(callback));
        id
    }
    pub fn publish_book_freshness(&self, update: &BookFreshness) {
        let _dispatch = self.dispatch.lock().unwrap();
        let callbacks: Vec<_> = self
            .state
            .lock()
            .unwrap()
            .book_callbacks
            .values()
            .cloned()
            .collect();
        for callback in callbacks {
            callback(update);
        }
    }
    pub fn metrics(&self) -> FeedMetrics {
        let mut snapshot = self.state.lock().unwrap().metrics.clone();
        if let Some(capture) = &self.capture {
            use std::sync::atomic::Ordering::Relaxed;
            snapshot.capture_submitted = capture.metrics.submitted.load(Relaxed);
            snapshot.capture_written = capture.metrics.written.load(Relaxed);
            snapshot.capture_durable = capture.metrics.durable.load(Relaxed);
            snapshot.capture_queue_depth = capture.metrics.queue_depth.load(Relaxed);
            snapshot.capture_queue_high_water = capture.metrics.queue_high_water.load(Relaxed);
            snapshot.capture_max_queue_wait_ns = capture.metrics.max_queue_wait_ns.load(Relaxed);
            snapshot.capture_errors = capture.metrics.errors.load(Relaxed);
            snapshot.capture_dropped = capture.metrics.dropped.load(Relaxed);
        }
        snapshot
    }
    pub fn close(&self) {
        let mut s = self.state.lock().unwrap();
        s.subscribers.clear();
        s.callbacks.clear();
        s.batch_callbacks.clear();
        s.book_callbacks.clear();
    }
    fn now(&self) -> i64 {
        self.origin.elapsed().as_nanos().min(i64::MAX as u128) as i64
    }
    pub fn publish(&self, record: NormalizedEvent) -> bool {
        self.publish_inner(record, true)
    }
    pub(crate) fn publish_ready(&self, record: NormalizedEvent) -> bool {
        self.publish_inner(record, false)
    }
    pub(crate) fn capture_enabled(&self) -> bool {
        self.capture.is_some()
    }
    pub(crate) fn capture_event(&self, record: NormalizedEvent) {
        self.capture(CaptureRecord::Event(record));
    }
    fn publish_inner(&self, record: NormalizedEvent, dedupe: bool) -> bool {
        let _dispatch = self.dispatch.lock().unwrap();
        let callbacks = {
            let mut state = self.state.lock().unwrap();
            if !accept(&mut state, &record, dedupe, self.now()) {
                return false;
            }
            state.callbacks.values().cloned().collect::<Vec<_>>()
        };
        for callback in callbacks {
            crate::diagnostics::record(record.envelope().ts_init_ns, "feed_publish");
            callback(&record.event);
        }
        self.deliver(&record.event);
        self.capture(CaptureRecord::Event(record));
        true
    }
    pub fn publish_batch(&self, records: Vec<NormalizedEvent>) -> bool {
        self.publish_batch_inner(records, true)
    }
    pub(crate) fn publish_batch_ready(&self, records: Vec<NormalizedEvent>) -> bool {
        self.publish_batch_inner(records, false)
    }
    fn publish_batch_inner(&self, records: Vec<NormalizedEvent>, dedupe: bool) -> bool {
        let _dispatch = self.dispatch.lock().unwrap();
        let (accepted, batch_callbacks, callbacks) = {
            let mut s = self.state.lock().unwrap();
            let records: Vec<_> = records
                .into_iter()
                .filter(|r| accept(&mut s, r, dedupe, self.now()))
                .collect();
            (
                records,
                s.batch_callbacks.values().cloned().collect::<Vec<_>>(),
                s.callbacks.values().cloned().collect::<Vec<_>>(),
            )
        };
        if accepted.is_empty() {
            return false;
        }
        let events: Vec<_> = if self.capture_enabled() {
            let events = accepted.iter().map(|r| r.event.clone()).collect();
            for record in accepted {
                self.capture(CaptureRecord::Event(record));
            }
            events
        } else {
            accepted.into_iter().map(|r| r.event).collect()
        };
        for callback in batch_callbacks {
            callback(&events);
        }
        let last = events.last().unwrap();
        for callback in callbacks {
            callback(last);
        }
        self.deliver(last);
        true
    }
    pub fn capture_metadata(&self, record: MetadataRecord) -> bool {
        if self.capture.is_none()
            || !self
                .state
                .lock()
                .unwrap()
                .metadata_dedupe
                .accept(&record.event_id, self.now())
        {
            return false;
        }
        self.capture(CaptureRecord::Metadata(record))
    }
    fn capture(&self, record: CaptureRecord) -> bool {
        if let Some(capture) = &self.capture {
            if capture.submit(record) {
                return true;
            }
            self.state.lock().unwrap().metrics.capture_dropped += 1;
        }
        false
    }
    pub(crate) fn capture_factor(
        &self,
        input: Arc<pm_contracts::factors::FactorInput>,
        received_ns: i64,
        event_id: String,
    ) -> bool {
        let Some(capture) = &self.capture else {
            return false;
        };
        if !self
            .state
            .lock()
            .unwrap()
            .metadata_dedupe
            .accept(&event_id, self.now())
        {
            return false;
        }
        if capture.submit_factor(input, received_ns, event_id) {
            return true;
        }
        self.state.lock().unwrap().metrics.capture_dropped += 1;
        false
    }
    fn deliver(&self, event: &CanonicalEvent) {
        let mut s = self.state.lock().unwrap();
        let mut dropped = 0;
        s.subscribers.retain(|tx| match tx.try_send(event.clone()) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                dropped += 1;
                true
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        });
        s.metrics.subscriber_dropped += dropped;
    }
}
fn accept(state: &mut State, record: &NormalizedEvent, dedupe: bool, now: i64) -> bool {
    let e = record.envelope();
    let track = e.ingest_track.as_deref().unwrap_or("unknown").to_owned();
    state.metrics.received += 1;
    state.metrics.tracks.entry(track.clone()).or_default().0 += 1;
    // 仅供直接注入公开接口的调用者；来源生产路径全部使用 ready 发布。
    let duplicate = dedupe
        && !state
            .compatibility
            .entry((e.source.clone(), e.stream.clone(), e.key.clone()))
            .or_insert_with(|| {
                if matches!(record.event, CanonicalEvent::Bar(_)) {
                    TtlDeduplicator::new(
                        crate::ingestion::KLINE_TTL_NS as i64,
                        crate::ingestion::KLINE_CAPACITY,
                    )
                    .unwrap()
                } else {
                    TtlDeduplicator::default()
                }
            })
            .accept(&e.event_id, now);
    if duplicate {
        state.metrics.duplicates += 1;
        return false;
    }
    state.metrics.accepted += 1;
    *state.metrics.sources.entry(e.source.clone()).or_default() += 1;
    state.metrics.tracks.entry(track).or_default().1 += 1;
    true
}
pub struct FeedReceiver {
    receiver: mpsc::Receiver<CanonicalEvent>,
}
impl DataFeed for FeedReceiver {
    type Error = crate::Error;
    async fn next_event(&mut self) -> Result<Option<CanonicalEvent>> {
        Ok(self.receiver.recv().await)
    }
}
impl FeedReceiver {
    pub async fn recv(&mut self) -> Option<CanonicalEvent> {
        self.receiver.recv().await
    }
}
