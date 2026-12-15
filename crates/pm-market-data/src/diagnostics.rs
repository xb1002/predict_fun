//! 隔离研究用接入时间线。未订阅时只读原子开关，不复制行情或记录原文。
use std::{
    sync::{
        RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    time::Instant,
};

#[derive(Debug)]
pub struct Sample {
    pub received_ns: i64,
    pub stage: &'static str,
    pub instant: Instant,
}

static ENABLED: AtomicBool = AtomicBool::new(false);
static DETAIL: AtomicBool = AtomicBool::new(false);
static LOST: AtomicU64 = AtomicU64::new(0);
static SINK: RwLock<Option<SyncSender<Sample>>> = RwLock::new(None);

pub struct Subscription;

pub fn subscribe(capacity: usize, detail: bool) -> crate::Result<(Subscription, Receiver<Sample>)> {
    crate::ensure(capacity > 0, "diagnostic capacity must be positive")?;
    let mut sink = SINK.write().expect("ingress diagnostic sink");
    crate::ensure(sink.is_none(), "ingress diagnostics already subscribed")?;
    let (tx, rx) = mpsc::sync_channel(capacity);
    *sink = Some(tx);
    DETAIL.store(detail, Ordering::Relaxed);
    ENABLED.store(true, Ordering::Release);
    Ok((Subscription, rx))
}

impl Drop for Subscription {
    fn drop(&mut self) {
        ENABLED.store(false, Ordering::Release);
        DETAIL.store(false, Ordering::Relaxed);
        *SINK.write().expect("ingress diagnostic sink") = None;
    }
}

pub fn lost() -> u64 {
    LOST.load(Ordering::Relaxed)
}

pub(crate) fn record_at(received_ns: i64, stage: &'static str, instant: Instant) {
    if !ENABLED.load(Ordering::Acquire)
        || (stage != "raw_received" && !DETAIL.load(Ordering::Relaxed))
    {
        return;
    }
    match SINK.try_read() {
        Ok(sink) => {
            if let Some(sink) = sink.as_ref()
                && sink
                    .try_send(Sample {
                        received_ns,
                        stage,
                        instant,
                    })
                    .is_err()
            {
                LOST.fetch_add(1, Ordering::Relaxed);
            }
        }
        Err(_) => {
            LOST.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub(crate) fn record(received_ns: i64, stage: &'static str) {
    if DETAIL.load(Ordering::Relaxed) {
        record_at(received_ns, stage, Instant::now());
    }
}
