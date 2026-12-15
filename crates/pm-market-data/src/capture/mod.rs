mod lifecycle;
mod parquet;
mod storage;

use crate::{CaptureRecord, Result, config::CaptureConfig};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};
pub use storage::{
    MarketDataStore, RecoverySummary, finalize_pending, publish_immutable, repair_jsonl_tail,
};

#[derive(Default)]
pub struct CaptureMetrics {
    pub submitted: AtomicU64,
    pub dropped: AtomicU64,
    pub written: AtomicU64,
    pub durable: AtomicU64,
    pub queue_depth: AtomicU64,
    pub queue_high_water: AtomicU64,
    pub max_queue_wait_ns: AtomicU64,
    pub errors: AtomicU64,
}
struct QueuedRecord {
    record: PendingRecord,
    enqueued: std::time::Instant,
}
enum PendingRecord {
    Ready(CaptureRecord),
    Factor {
        input: Arc<pm_contracts::factors::FactorInput>,
        received_ns: i64,
        event_id: String,
    },
}
impl PendingRecord {
    fn materialize(self) -> Result<CaptureRecord> {
        match self {
            Self::Ready(record) => Ok(record),
            Self::Factor {
                input,
                received_ns,
                event_id,
            } => Ok(CaptureRecord::Metadata(crate::MetadataRecord {
                source: "factors".into(),
                stream: "factor_input_v1".into(),
                key: "factor_inputs".into(),
                event_id,
                ts_event_ns: received_ns,
                ts_init_ns: received_ns,
                server_time_source: "capture_receive_time".into(),
                ingest_track: Some("factor".into()),
                payload: serde_json::to_value(input.as_ref())?,
            })),
        }
    }
}
#[derive(Clone)]
pub struct CaptureSender {
    sender: Arc<Mutex<Option<mpsc::SyncSender<QueuedRecord>>>>,
    pub metrics: Arc<CaptureMetrics>,
}
impl CaptureSender {
    pub fn submit(&self, record: CaptureRecord) -> bool {
        self.submit_pending(PendingRecord::Ready(record))
    }
    pub(crate) fn submit_factor(
        &self,
        input: Arc<pm_contracts::factors::FactorInput>,
        received_ns: i64,
        event_id: String,
    ) -> bool {
        self.submit_pending(PendingRecord::Factor {
            input,
            received_ns,
            event_id,
        })
    }
    fn submit_pending(&self, record: PendingRecord) -> bool {
        let sender = self.sender.lock().unwrap();
        let depth = self.metrics.queue_depth.fetch_add(1, Ordering::Relaxed) + 1;
        if let Some(sender) = sender.as_ref()
            && sender
                .try_send(QueuedRecord {
                    record,
                    enqueued: std::time::Instant::now(),
                })
                .is_ok()
        {
            self.metrics
                .queue_high_water
                .fetch_max(depth, Ordering::Relaxed);
            self.metrics.submitted.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        self.metrics.queue_depth.fetch_sub(1, Ordering::Relaxed);
        self.metrics.dropped.fetch_add(1, Ordering::Relaxed);
        false
    }
}
pub struct CaptureWorker {
    pub sender: CaptureSender,
    task: JoinHandle<Result<()>>,
}
impl CaptureWorker {
    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }
    pub fn start(root: PathBuf, config: CaptureConfig) -> Result<Self> {
        crate::ensure(
            config.queue_capacity > 0 && config.batch_size > 0,
            "invalid capture bounds",
        )?;
        let mut store = MarketDataStore::new(root, config.clone())?;
        store.recover(crate::time::now_ns())?;
        let (tx, rx) = mpsc::sync_channel(config.queue_capacity);
        let metrics = Arc::new(CaptureMetrics::default());
        let sender = CaptureSender {
            sender: Arc::new(Mutex::new(Some(tx))),
            metrics: metrics.clone(),
        };
        let task = thread::Builder::new()
            .name("pm-capture".into())
            .spawn(move || {
                let mut health_at = std::time::Instant::now();
                let mut committed_at = std::time::Instant::now();
                let mut dirty = false;
                // 小批次合并提交，避免低流量时每个事件都触发一次磁盘屏障。
                // 此窗口只影响尚未提交的数据，交易线程不等待它。
                let commit_interval = Duration::from_millis(10);
                let commit = |store: &MarketDataStore| -> Result<()> {
                    store.sync_replay().inspect_err(|_| {
                        metrics.errors.fetch_add(1, Ordering::Relaxed);
                    })?;
                    metrics
                        .durable
                        .store(metrics.written.load(Ordering::Relaxed), Ordering::Relaxed);
                    Ok(())
                };
                loop {
                    let timeout = if dirty {
                        commit_interval.saturating_sub(committed_at.elapsed())
                    } else {
                        Duration::from_millis(200)
                    };
                    match rx.recv_timeout(timeout) {
                        Ok(record) => {
                            let records = std::iter::once(record)
                                .chain(rx.try_iter().take(config.batch_size - 1));
                            for queued in records {
                                metrics.queue_depth.fetch_sub(1, Ordering::Relaxed);
                                metrics.max_queue_wait_ns.fetch_max(
                                    queued
                                        .enqueued
                                        .elapsed()
                                        .as_nanos()
                                        .min(u128::from(u64::MAX))
                                        as u64,
                                    Ordering::Relaxed,
                                );
                                match queued
                                    .record
                                    .materialize()
                                    .and_then(|record| store.append(&record))
                                {
                                    Ok(()) => {
                                        metrics.written.fetch_add(1, Ordering::Relaxed);
                                    }
                                    Err(error) => {
                                        metrics.errors.fetch_add(1, Ordering::Relaxed);
                                        tracing::error!(%error,"capture write failed");
                                        return Err(error);
                                    }
                                }
                            }
                            dirty |= config.replay_journal_enabled;
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                    if dirty && committed_at.elapsed() >= commit_interval {
                        commit(&store)?;
                        dirty = false;
                        committed_at = std::time::Instant::now();
                    }
                    if let Err(error) = store.maintain(crate::time::now_ns()) {
                        metrics.errors.fetch_add(1, Ordering::Relaxed);
                        tracing::error!(%error,"capture maintenance failed");
                    }
                    if health_at.elapsed() >= Duration::from_secs(10) {
                        store.record_health(&metrics)?;
                        health_at = std::time::Instant::now();
                    }
                }
                if dirty {
                    commit(&store)?;
                }
                store.record_health(&metrics)?;
                store.close()
            })?;
        Ok(Self { sender, task })
    }
    pub fn close(self) -> Result<()> {
        self.sender.sender.lock().unwrap().take();
        self.task
            .join()
            .map_err(|_| crate::Error::Invalid("capture thread panicked".into()))?
    }
}

#[cfg(test)]
mod factor_capture_tests {
    use super::*;
    use pm_contracts::factors::*;

    fn input() -> Arc<FactorInput> {
        Arc::new(FactorInput::ContinuityLost {
            key: InputKey {
                source: "binance_depth".into(),
                instrument: "BTCUSDT.BINANCE".into(),
                kind: InputKind::Book,
                period_ns: None,
            },
            epoch: 1,
            reason: "test".into(),
        })
    }

    #[test]
    fn typed_queue_shares_input_freezes_receive_time_and_counts_full_closed() {
        let (tx, rx) = mpsc::sync_channel(1);
        let sender = CaptureSender {
            sender: Arc::new(Mutex::new(Some(tx))),
            metrics: Arc::default(),
        };
        let value = input();
        assert!(sender.submit_factor(value.clone(), 123, "factor_input:123:0".into()));
        assert_eq!(Arc::strong_count(&value), 2);
        assert!(!sender.submit_factor(value.clone(), 124, "full".into()));
        let pending = rx.try_recv().unwrap();
        std::thread::sleep(Duration::from_millis(2));
        let CaptureRecord::Metadata(record) = pending.record.materialize().unwrap() else {
            panic!()
        };
        assert_eq!(record.ts_init_ns, 123);
        assert_eq!(record.ts_event_ns, 123);
        assert_eq!(record.event_id, "factor_input:123:0");
        assert_eq!(
            record.payload,
            serde_json::to_value(value.as_ref()).unwrap()
        );
        sender.metrics.queue_depth.fetch_sub(1, Ordering::Relaxed);
        sender.sender.lock().unwrap().take();
        assert!(!sender.submit_factor(value, 125, "closed".into()));
        assert_eq!(sender.metrics.submitted.load(Ordering::Relaxed), 1);
        assert_eq!(sender.metrics.dropped.load(Ordering::Relaxed), 2);
        assert_eq!(sender.metrics.queue_depth.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn factor_writer_drains_same_queue_and_preserves_visible_time() {
        for format in [
            crate::config::ReplayFormat::Jsonl,
            crate::config::ReplayFormat::Compact,
        ] {
            let root = tempfile::tempdir().unwrap();
            let worker = CaptureWorker::start(
                root.path().into(),
                CaptureConfig {
                    replay_journal_enabled: true,
                    replay_format: format,
                    ..Default::default()
                },
            )
            .unwrap();
            let metrics = worker.sender.metrics.clone();
            for n in 0..10 {
                assert!(worker.sender.submit_factor(
                    input(),
                    123 + n,
                    format!("factor_input:123:{n}")
                ));
            }
            worker.close().unwrap();
            assert_eq!(metrics.written.load(Ordering::Relaxed), 10);
            assert_eq!(metrics.durable.load(Ordering::Relaxed), 10);
            assert_eq!(metrics.queue_depth.load(Ordering::Relaxed), 0);
            let manifest = std::fs::read_dir(root.path().join("replay"))
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| p.to_string_lossy().ends_with(".stream.json"))
                .unwrap();
            let mut text = String::new();
            std::io::Read::read_to_string(
                &mut pm_archive::input::open(&manifest).unwrap().reader,
                &mut text,
            )
            .unwrap();
            let rows: Vec<serde_json::Value> = text
                .lines()
                .map(|s| serde_json::from_str(s).unwrap())
                .filter(|v: &serde_json::Value| v["metadata"]["stream"] == "factor_input_v1")
                .collect();
            assert_eq!(rows.len(), 10);
            for (n, row) in rows.iter().enumerate() {
                assert_eq!(row["metadata"]["ts_init_ns"], 123 + n as i64);
                assert!(row["metadata"]["event_id"].is_null());
                assert_eq!(
                    row["metadata"]["payload"],
                    serde_json::to_value(input().as_ref()).unwrap()
                );
            }
        }
    }
}
