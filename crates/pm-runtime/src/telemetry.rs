//! 被动订单观测。所有热路径发送都是有界 try_send，不等待磁盘或接收方。
use serde::Serialize;
use std::{
    future::Future,
    sync::{
        OnceLock, RwLock,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Stamp {
    pub wall_ns: i64,
    pub mono_ns: u64,
}
static ORIGIN: OnceLock<Instant> = OnceLock::new();
impl Stamp {
    pub fn now() -> Self {
        let origin = ORIGIN.get_or_init(Instant::now);
        Self {
            wall_ns: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("epoch")
                .as_nanos() as i64,
            mono_ns: origin.elapsed().as_nanos() as u64,
        }
    }
}
#[derive(Clone, Debug)]
pub enum Observation {
    Fact(Fact),
    /// 隔离研究使用的分段，不伪装成订单或交易所回报。
    Diagnostic(Diagnostic),
}
#[derive(Clone, Debug, Serialize)]
pub struct Diagnostic {
    pub scope: &'static str,
    pub id: String,
    pub stage: &'static str,
    pub stamp: Stamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

pub fn diagnostic_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("PM_MOCK_POST_STAGE_TRACE").is_ok()) && active()
}

pub fn diagnostic(scope: &'static str, id: &str, stage: &'static str) {
    if diagnostic_enabled() {
        emit(Observation::Diagnostic(Diagnostic {
            scope,
            id: id.into(),
            stage,
            stamp: Stamp::now(),
            value: None,
        }));
    }
}
#[derive(Clone, Debug, Serialize)]
pub struct Fact {
    pub stage: &'static str,
    pub venue_order_id: String,
    pub client_order_id: Option<String>,
    pub request_id: u64,
    pub operation: &'static str,
    pub stamp: Stamp,
    pub status: Option<u16>,
    pub outcome: Option<&'static str>,
    pub duration_ns: Option<u64>,
    /// 仅 POST 起点携带；与本地处理门禁使用同一个采样时刻。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_to_post_ns: Option<u64>,
}
static SINK: RwLock<Option<SyncSender<Observation>>> = RwLock::new(None);
static LOST: AtomicU64 = AtomicU64::new(0);
static REQUEST_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
pub struct Subscription;
pub fn subscribe(capacity: usize) -> Result<(Subscription, Receiver<Observation>), &'static str> {
    if capacity == 0 {
        return Err("telemetry capacity must be positive");
    }
    let (tx, rx) = mpsc::sync_channel(capacity);
    let mut sink = SINK.write().expect("telemetry sink");
    if sink.is_some() {
        return Err("telemetry already subscribed");
    }
    *sink = Some(tx);
    Ok((Subscription, rx))
}
impl Drop for Subscription {
    fn drop(&mut self) {
        *SINK.write().expect("telemetry sink") = None;
    }
}
pub fn lost() -> u64 {
    LOST.load(Ordering::Relaxed)
}

pub fn active() -> bool {
    SINK.try_read().is_ok_and(|s| s.is_some())
}
pub fn emit(value: Observation) {
    match SINK.try_read() {
        Ok(s) => {
            if let Some(tx) = s.as_ref() {
                if tx.try_send(value).is_err() {
                    LOST.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        Err(_) => {
            LOST.fetch_add(1, Ordering::Relaxed);
        }
    }
}
pub fn link(client: &str, venue: &str, signing_ns: Option<u64>) {
    if !active() {
        return;
    }
    emit(Observation::Fact(Fact {
        stage: "link",
        venue_order_id: venue.into(),
        client_order_id: Some(client.into()),
        request_id: 0,
        operation: "submit",
        stamp: Stamp::now(),
        status: None,
        outcome: None,
        duration_ns: signing_ns,
        local_to_post_ns: None,
    }));
}
pub fn ready(client: &str) {
    if !active() {
        return;
    }
    emit(Observation::Fact(Fact {
        stage: "ready",
        venue_order_id: String::new(),
        client_order_id: Some(client.into()),
        request_id: 0,
        operation: "submit",
        stamp: Stamp::now(),
        status: None,
        outcome: None,
        duration_ns: None,
        local_to_post_ns: None,
    }));
}

struct Context {
    ids: Vec<String>,
    operation: &'static str,
    request: AtomicU64,
}
tokio::task_local! { static CONTEXT: Context; }

pub async fn scope<T>(
    ids: Vec<String>,
    operation: &'static str,
    future: impl Future<Output = T>,
) -> T {
    CONTEXT
        .scope(
            Context {
                ids,
                operation,
                request: AtomicU64::new(0),
            },
            future,
        )
        .await
}
#[derive(Debug)]
pub struct Request {
    id: u64,
    operation: &'static str,
    ids: Vec<String>,
    start: Stamp,
    local_to_post_ns: Option<u64>,
}
pub fn request_start(stamp: Stamp, local_to_post_ns: Option<u64>) -> Option<Request> {
    if !active() {
        return None;
    }
    CONTEXT
        .try_with(|ctx| {
            let id = REQUEST_ID.fetch_add(1, Ordering::Relaxed);
            ctx.request.store(id, Ordering::Relaxed);
            let request = Request {
                id,
                operation: ctx.operation,
                ids: ctx.ids.clone(),
                start: stamp,
                local_to_post_ns,
            };
            request.publish("http_start", request.start, None, None);
            request
        })
        .ok()
}
impl Request {
    fn publish(
        &self,
        stage: &'static str,
        stamp: Stamp,
        status: Option<u16>,
        outcome: Option<&'static str>,
    ) {
        for venue in &self.ids {
            emit(Observation::Fact(Fact {
                stage,
                venue_order_id: venue.clone(),
                client_order_id: None,
                request_id: self.id,
                operation: self.operation,
                stamp,
                status,
                outcome,
                duration_ns: (stage != "http_start")
                    .then(|| stamp.mono_ns.saturating_sub(self.start.mono_ns)),
                local_to_post_ns: (stage == "http_start")
                    .then_some(self.local_to_post_ns)
                    .flatten(),
            }));
        }
    }
    pub fn checkpoint(&self, stage: &'static str, status: u16) {
        if diagnostic_enabled() {
            self.publish(stage, Stamp::now(), Some(status), None);
        }
    }

    pub fn finish(self, status: Option<u16>, outcome: &'static str) {
        self.publish("http_end", Stamp::now(), status, Some(outcome));
    }
}
pub fn business(venue: &str, outcome: &'static str) {
    let _ = CONTEXT.try_with(|ctx| {
        let id = ctx.request.load(Ordering::Relaxed);
        if id == 0 {
            return;
        }
        emit(Observation::Fact(Fact {
            stage: "http_result",
            venue_order_id: venue.into(),
            client_order_id: None,
            request_id: id,
            operation: ctx.operation,
            stamp: Stamp::now(),
            status: None,
            outcome: Some(outcome),
            duration_ns: None,
            local_to_post_ns: None,
        }));
    });
}
