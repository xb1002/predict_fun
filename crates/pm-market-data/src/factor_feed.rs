//! 有界因子输入；溢出控制和恢复请求位于数据队列之外。
use pm_contracts::{Validate, factors::*};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::mpsc;
type Recorder = Arc<dyn Fn(Arc<FactorInput>) + Send + Sync>;
type Waker = Arc<Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>;
#[derive(Default)]
struct Inner {
    subscribers: Mutex<Vec<Subscriber>>,
    requests: Mutex<BTreeSet<InputKey>>,
    recorder: Mutex<Option<Recorder>>,
    overflows: AtomicU64,
}
#[derive(Clone, Default)]
pub struct FactorFeed(Arc<Inner>);
struct Subscriber {
    tx: mpsc::Sender<Arc<FactorInput>>,
    lost: Arc<Mutex<BTreeMap<InputKey, u64>>>,
    generation: Arc<AtomicU64>,
    waker: Waker,
}
pub struct FactorReceiver {
    rx: mpsc::Receiver<Arc<FactorInput>>,
    lost: Arc<Mutex<BTreeMap<InputKey, u64>>>,
    generation: Arc<AtomicU64>,
    seen: u64,
    feed: FactorFeed,
    waker: Waker,
}
fn keys(input: &FactorInput) -> Vec<(InputKey, u64)> {
    match input {
        FactorInput::Append(rs) => rs.iter().map(|r| (r.key.clone(), r.epoch)).collect(),
        FactorInput::ReplaceRange { key, epoch, .. }
        | FactorInput::ContinuityLost { key, epoch, .. }
        | FactorInput::Recovered { key, epoch, .. } => vec![(key.clone(), *epoch)],
    }
}
impl FactorFeed {
    pub fn subscribe(&self, capacity: usize) -> crate::Result<FactorReceiver> {
        crate::ensure(capacity > 0, "factor queue capacity must be positive")?;
        let (tx, rx) = mpsc::channel(capacity);
        let lost = Arc::new(Mutex::new(BTreeMap::new()));
        let generation = Arc::new(AtomicU64::new(0));
        let waker = Waker::default();
        self.0.subscribers.lock().unwrap().push(Subscriber {
            tx,
            lost: lost.clone(),
            generation: generation.clone(),
            waker: waker.clone(),
        });
        Ok(FactorReceiver {
            rx,
            lost,
            generation,
            seen: 0,
            feed: self.clone(),
            waker,
        })
    }
    pub fn set_recorder(&self, recorder: impl Fn(Arc<FactorInput>) + Send + Sync + 'static) {
        *self.0.recorder.lock().unwrap() = Some(Arc::new(recorder));
    }
    pub fn take_recovery_requests(&self) -> BTreeSet<InputKey> {
        std::mem::take(&mut *self.0.requests.lock().unwrap())
    }
    pub fn take_recovery_request(&self, key: &InputKey) -> bool {
        self.0.requests.lock().unwrap().remove(key)
    }
    pub fn overflows(&self) -> u64 {
        self.0.overflows.load(Ordering::Relaxed)
    }
    pub fn publish(&self, input: FactorInput) -> crate::Result<()> {
        input.validate()?;
        let input = Arc::new(input);
        if let Some(record) = self.0.recorder.lock().unwrap().as_ref() {
            record(input.clone());
        }
        self.0.subscribers.lock().unwrap().retain(|s| {
            let keep = match s.tx.try_send(input.clone()) {
                Ok(()) => true,
                Err(mpsc::error::TrySendError::Closed(_)) => false,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    self.0.overflows.fetch_add(1, Ordering::Relaxed);
                    s.generation.fetch_add(1, Ordering::Release);
                    for (key, epoch) in keys(&input) {
                        s.lost
                            .lock()
                            .unwrap()
                            .entry(key.clone())
                            .and_modify(|v| *v = (*v).max(epoch))
                            .or_insert(epoch);
                        self.0.requests.lock().unwrap().insert(key);
                    }
                    true
                }
            };
            if keep {
                if let Some(wake) = s.waker.lock().unwrap().as_ref() {
                    wake();
                }
            }
            keep
        });
        Ok(())
    }
}
impl FactorReceiver {
    pub fn bind_waker(&mut self, wake: impl Fn() + Send + Sync + 'static) {
        let wake = Arc::new(wake);
        *self.waker.lock().unwrap() = Some(wake.clone());
        wake();
    }
    pub fn unbind_waker(&mut self) {
        *self.waker.lock().unwrap() = None;
    }
    pub fn has_pending(&self) -> bool {
        !self.rx.is_empty()
            || !self.lost.lock().unwrap().is_empty()
            || self.generation.load(Ordering::Acquire) != self.seen
    }
    pub fn request_recovery(&self, key: &InputKey) {
        self.feed.0.requests.lock().unwrap().insert(key.clone());
    }
    pub fn try_control(&mut self) -> Option<Arc<FactorInput>> {
        let generation = self.generation.load(Ordering::Acquire);
        if generation != self.seen {
            self.seen = generation;
            // 丢弃溢出前的排队数据，禁止旧恢复通知越过新失效状态。
            for _ in 0..self.rx.len() {
                if let Ok(input) = self.rx.try_recv() {
                    for (key, epoch) in keys(&input) {
                        self.lost
                            .lock()
                            .unwrap()
                            .entry(key.clone())
                            .and_modify(|v| *v = (*v).max(epoch))
                            .or_insert(epoch);
                        self.feed.0.requests.lock().unwrap().insert(key);
                    }
                }
            }
        }
        if let Some((key, epoch)) = self.lost.lock().unwrap().pop_first() {
            return Some(Arc::new(FactorInput::ContinuityLost {
                key,
                epoch,
                reason: "factor input queue overflow; explicit recovery required".into(),
            }));
        }
        None
    }
    pub fn try_next(&mut self) -> Option<Arc<FactorInput>> {
        self.try_control().or_else(|| self.rx.try_recv().ok())
    }
}
