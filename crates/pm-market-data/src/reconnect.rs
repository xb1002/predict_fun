use crate::{Result, ensure, time::now_ns};
use futures_util::{SinkExt, StreamExt, future::BoxFuture};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::{
    sync::{Notify, mpsc, watch},
    task::JoinHandle,
    time::{Instant, sleep, sleep_until},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Clone, Debug)]
pub struct RawMessage {
    pub text: String,
    pub received_at_ns: i64,
    /// 每次握手成功递增；旧会话排空后才允许新会话进入。
    pub session_id: u64,
}
struct QueuedRaw {
    message: RawMessage,
    enqueued: std::time::Instant,
}

#[derive(Default)]
pub struct DurationTotals {
    count: AtomicU64,
    total_ns: AtomicU64,
    max_ns: AtomicU64,
}
impl DurationTotals {
    fn observe(&self, ns: u64) {
        self.total_ns.fetch_add(ns, Ordering::Relaxed);
        self.max_ns.fetch_max(ns, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn snapshot(&self) -> serde_json::Value {
        let count = self.count.load(Ordering::Relaxed);
        serde_json::json!({"count":count,"mean_ns":if count == 0 { 0.0 } else {
            self.total_ns.load(Ordering::Relaxed) as f64 / count as f64
        },"max_ns":self.max_ns.load(Ordering::Relaxed)})
    }
}
pub type MessageHandler = Arc<dyn Fn(RawMessage) -> BoxFuture<'static, Result<()>> + Send + Sync>;
#[derive(Clone, Debug, Default)]
pub struct TrackSettings {
    pub subscriptions: Vec<String>,
    pub generation: u64,
    pub reconnect_reason: Option<String>,
}
#[derive(Clone)]
pub struct ConnectionConfig {
    pub name: String,
    pub url: String,
    pub heartbeat: Option<String>,
    pub heartbeat_interval: Duration,
    pub idle_timeout: Duration,
    pub reconnect_min: Duration,
    pub reconnect_max: Duration,
    pub max_queued_bytes: usize,
    pub heartbeat_reply: Option<fn(&str) -> Option<String>>,
    pub reconnect_notice: Option<fn(&str) -> bool>,
    pub subscription_update: Option<fn(&[String], &[String]) -> Vec<String>>,
    pub session_changed: Option<Arc<dyn Fn(Option<u64>) + Send + Sync>>,
    pub transport_fault: Option<Arc<dyn Fn(u64, &str) + Send + Sync>>,
}
impl ConnectionConfig {
    pub fn new(name: String, url: String) -> Self {
        Self {
            name,
            url,
            heartbeat: None,
            heartbeat_interval: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(30),
            reconnect_min: Duration::from_secs(1),
            reconnect_max: Duration::from_secs(30),
            max_queued_bytes: 16 * 1024 * 1024,
            heartbeat_reply: None,
            reconnect_notice: None,
            subscription_update: None,
            session_changed: None,
            transport_fault: None,
        }
    }
}
#[derive(Default)]
pub struct ConnectionMetrics {
    pub raw_queue_wait: DurationTotals,
    pub raw_handler: DurationTotals,
    pub connected: AtomicBool,
    pub last_received_ns: AtomicI64,
    pub disconnected_at_ns: AtomicI64,
    pub last_recovery_ns: AtomicU64,
    pub queued_bytes: AtomicUsize,
    pub queue_high_water_bytes: AtomicUsize,
    pub connections: AtomicU64,
    pub reconnects: AtomicU64,
    pub received: AtomicU64,
    pub processed: AtomicU64,
    pub overflows: AtomicU64,
    pub errors: AtomicU64,
    reconnect_diagnostics: Mutex<ReconnectDiagnostics>,
}
#[derive(Default, serde::Serialize)]
struct ReconnectDiagnostics {
    counts: BTreeMap<String, u64>,
    recent: VecDeque<serde_json::Value>,
}
impl ConnectionMetrics {
    pub fn reconnect_health(&self) -> serde_json::Value {
        serde_json::to_value(&*self.reconnect_diagnostics.lock().unwrap()).unwrap()
    }
    fn record_reconnect(&self, reason: &str, record: serde_json::Value) {
        let mut diagnostics = self.reconnect_diagnostics.lock().unwrap();
        *diagnostics.counts.entry(reason.into()).or_default() += 1;
        if diagnostics.recent.len() == 64 {
            diagnostics.recent.pop_front();
        }
        diagnostics.recent.push_back(record);
    }
}
pub struct TrackHandle {
    pub name: String,
    pub settings: watch::Sender<TrackSettings>,
    pub metrics: Arc<ConnectionMetrics>,
    task: JoinHandle<Result<()>>,
}
impl TrackHandle {
    pub fn reconnect(&self) {
        self.settings.send_modify(|s| {
            s.generation = s.generation.wrapping_add(1);
            s.reconnect_reason = Some("manual_reconnect".into());
        });
    }
    pub async fn join(self) -> Result<()> {
        self.task.await?
    }
}
pub fn is_business(text: &str) -> bool {
    let text = text.trim();
    !text.is_empty() && !text.eq_ignore_ascii_case("PING") && !text.eq_ignore_ascii_case("PONG")
}
pub fn reconnect_delay(attempt: u32, min: Duration, max: Duration, random: f64) -> Duration {
    let seconds = (min.as_secs_f64() * 2f64.powi(attempt.min(30) as i32)).min(max.as_secs_f64());
    Duration::from_secs_f64((seconds * (0.8 + random * 0.4)).min(max.as_secs_f64()))
}

pub fn spawn(
    config: ConnectionConfig,
    initial: TrackSettings,
    mut stop: watch::Receiver<bool>,
    handler: MessageHandler,
) -> Result<TrackHandle> {
    ensure(
        config.max_queued_bytes > 0
            && !config.idle_timeout.is_zero()
            && !config.heartbeat_interval.is_zero()
            && !config.reconnect_min.is_zero()
            && config.reconnect_max >= config.reconnect_min,
        "invalid connection bounds",
    )?;
    let drain_before_reconnect = config.session_changed.is_some();
    let (settings, mut settings_rx) = watch::channel(initial);
    let metrics = Arc::new(ConnectionMetrics {
        ..Default::default()
    });
    let name = config.name.clone();
    let task_metrics = metrics.clone();
    let task = tokio::spawn(async move {
        let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<QueuedRaw>();
        let queued = Arc::new(AtomicUsize::new(0));
        let pending = Arc::new(AtomicUsize::new(0));
        let drained = Arc::new(Notify::new());
        let (q, p, n, m) = (
            queued.clone(),
            pending.clone(),
            drained.clone(),
            task_metrics.clone(),
        );
        let handler_fault = config.transport_fault.clone();
        let worker_name = config.name.clone();
        let worker = tokio::spawn(async move {
            while let Some(raw) = raw_rx.recv().await {
                m.raw_queue_wait
                    .observe(raw.enqueued.elapsed().as_nanos().min(u64::MAX as u128) as u64);
                let raw = raw.message;
                crate::diagnostics::record(raw.received_at_ns, "raw_started");
                q.fetch_sub(raw.text.len(), Ordering::Relaxed);
                m.queued_bytes
                    .store(q.load(Ordering::Relaxed), Ordering::Relaxed);
                let started = std::time::Instant::now();
                let session_id = raw.session_id;
                if let Err(error) = handler(raw).await {
                    m.errors.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(track=%worker_name,session_id,%error,"WebSocket message failed");
                    if let Some(fault) = &handler_fault {
                        fault(session_id, "handler_failed");
                    }
                } else {
                    m.processed.fetch_add(1, Ordering::Relaxed);
                }
                m.raw_handler
                    .observe(started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
                if p.fetch_sub(1, Ordering::SeqCst) == 1 {
                    n.notify_one();
                }
                // 已就绪的 recv 不会主动让出；逐帧让节点处理本帧，避免连续解析积压桥接消息。
                tokio::task::yield_now().await;
            }
            Ok::<_, std::io::Error>(())
        });
        let mut attempt = 0;
        while !*stop.borrow() && stop.has_changed().is_ok() {
            let mut reason = "transport_error";
            let mut detail = serde_json::Value::Null;
            let mut phase = "connect";
            let mut connected_at = None;
            let mut session_id = 0;
            let result: Result<()> = async {
                let connection = tokio::select! {
                    _ = stop.changed() => return Ok(()),
                    result = tokio::time::timeout(Duration::from_secs(10), connect_async(&config.url)) => result.map_err(|_| crate::Error::Invalid("WebSocket connect timeout".into()))??,
                };
                let (mut socket,_) = connection;
                connected_at = Some(Instant::now());
                task_metrics.connected.store(true, Ordering::Relaxed);
                let disconnected = task_metrics.disconnected_at_ns.swap(0, Ordering::Relaxed);
                if disconnected > 0 { task_metrics.last_recovery_ns.store(now_ns().saturating_sub(disconnected).max(0) as u64, Ordering::Relaxed); }
                session_id = task_metrics.connections.fetch_add(1,Ordering::Relaxed) + 1;
                if let Some(changed) = &config.session_changed { changed(Some(session_id)); }
                attempt = 0;
                phase = "subscribe";
                let initial = settings_rx.borrow_and_update().clone();
                for subscription in &initial.subscriptions { socket.send(Message::Text(subscription.clone().into())).await?; }
                let mut subscriptions = initial.subscriptions;
                let mut generation = initial.generation;
                let mut last_business = Instant::now();
                let mut heartbeat_at = Instant::now() + config.heartbeat_interval;
                loop {
                    phase = "read";
                    tokio::select! {
                        _ = stop.changed() => break,
                        changed = settings_rx.changed() => {
                            if changed.is_err() { reason = "settings_closed"; break; }
                            let settings = settings_rx.borrow_and_update().clone();
                            if generation != settings.generation {
                                reason = "generation_changed";
                                detail = serde_json::json!({"from":generation,"to":settings.generation,"requested_reason":settings.reconnect_reason});
                                break;
                            }
                            generation = settings.generation;
                            phase = "subscription_update";
                            let messages = config.subscription_update.map_or_else(||settings.subscriptions.clone(), |update|update(&subscriptions,&settings.subscriptions));
                            for subscription in messages { socket.send(Message::Text(subscription.into())).await?; }
                            subscriptions = settings.subscriptions;
                        },
                        _ = sleep_until(last_business + config.idle_timeout) => {
                            reason = "business_idle";
                            detail = serde_json::json!({"idle_ms":last_business.elapsed().as_millis(),"timeout_ms":config.idle_timeout.as_millis()});
                            tracing::warn!(track=%config.name,"business idle timeout"); break;
                        },
                        _ = sleep_until(heartbeat_at), if config.heartbeat.is_some() => {
                            phase = "heartbeat_send";
                            socket.send(Message::Text(config.heartbeat.as_ref().unwrap().clone().into())).await?;
                            heartbeat_at = Instant::now() + config.heartbeat_interval;
                        },
                        received = socket.next() => {
                            let Some(received) = received else { reason = "stream_ended"; break; };
                            let received_at_ns = now_ns();
                            let received_at = Instant::now();
                            crate::diagnostics::record_at(received_at_ns, "raw_received", received_at.into_std());
                            let text = match received? {
                                Message::Text(v) => v.to_string(),
                                Message::Binary(v) => { phase = "decode_binary"; String::from_utf8(v.to_vec()).map_err(|e| crate::Error::Invalid(e.to_string()))? },
                                Message::Ping(v) => { phase = "pong_send"; socket.send(Message::Pong(v)).await?; continue; },
                                Message::Pong(_) => continue,
                                Message::Close(frame) => {
                                    reason = "remote_close";
                                    detail = frame.map_or(serde_json::Value::Null, |f|serde_json::json!({"code":u16::from(f.code),"reason":f.reason.to_string()}));
                                    break;
                                },
                                _ => continue,
                            };
                            if config.reconnect_notice.is_some_and(|notice| notice(&text)) {
                                reason = "server_reconnect";
                                break;
                            }
                            if is_business(&text) { last_business = Instant::now(); }
                            if let Some(reply) = config.heartbeat_reply.and_then(|reply| reply(&text)) {
                                phase = "heartbeat_reply";
                                socket.send(Message::Text(reply.into())).await?;
                            }
                            task_metrics.received.fetch_add(1,Ordering::Relaxed);
                            task_metrics.last_received_ns.store(received_at_ns, Ordering::Relaxed);
                            let size = text.len();
                            pending.fetch_add(1,Ordering::SeqCst);
                            let bytes = queued.fetch_add(size,Ordering::Relaxed) + size;
                            task_metrics.queued_bytes.store(bytes, Ordering::Relaxed);
                            task_metrics.queue_high_water_bytes.fetch_max(bytes, Ordering::Relaxed);
                            crate::diagnostics::record(received_at_ns, "raw_queued");
                            phase = "queue_enqueue";
                            raw_tx.send(QueuedRaw { message: RawMessage { text, received_at_ns, session_id }, enqueued: std::time::Instant::now() }).map_err(|_| crate::Error::Invalid("message worker stopped".into()))?;
                            if bytes > config.max_queued_bytes {
                                reason = "raw_queue_overflow";
                                detail = serde_json::json!({"bytes":bytes,"limit":config.max_queued_bytes});
                                task_metrics.overflows.fetch_add(1,Ordering::Relaxed);
                                if let Some(fault)=&config.transport_fault {fault(session_id,"raw_queue_overflow");}
                                // 先停止接收并排空，包括触发溢出的最后一帧，再重连。
                                drop(socket);
                                while pending.load(Ordering::SeqCst) != 0 { drained.notified().await; }
                                return Ok(());
                            }
                            tokio::task::yield_now().await;
                        }
                    }
                }
                Ok(())
            }.await;
            let disconnected_at_ns = now_ns();
            let session_duration_ms = connected_at.map(|at| at.elapsed().as_millis());
            task_metrics.connected.store(false, Ordering::Relaxed);
            if let Some(changed) = &config.session_changed {
                changed(None);
            }
            task_metrics
                .disconnected_at_ns
                .compare_exchange(0, now_ns(), Ordering::Relaxed, Ordering::Relaxed)
                .ok();
            if let Err(error) = result {
                detail = serde_json::json!({"phase":phase,"error":error.to_string()});
                task_metrics.errors.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(track=%config.name,%error,"WebSocket reconnecting");
            }
            if drain_before_reconnect {
                // 保留已收到的消息及其采集顺序，避免旧增量在新快照之后进入共享盘口。
                while pending.load(Ordering::SeqCst) != 0 {
                    tokio::select! { _ = stop.changed() => break, _ = drained.notified() => {} }
                }
            }
            if *stop.borrow() || stop.has_changed().is_err() {
                break;
            }
            let delay = reconnect_delay(
                attempt,
                config.reconnect_min,
                config.reconnect_max,
                rand::random(),
            );
            attempt = attempt.saturating_add(1);
            task_metrics.reconnects.fetch_add(1, Ordering::Relaxed);
            let record = serde_json::json!({"at_ns":disconnected_at_ns,"session_id":session_id,
                "reason":reason,"detail":detail,"session_duration_ms":session_duration_ms,
                "retry_delay_ms":delay.as_millis(),"queued_bytes":task_metrics.queued_bytes.load(Ordering::Relaxed),
                "pending_messages":pending.load(Ordering::SeqCst)});
            tracing::warn!(track=%config.name,diagnostic=%record,"WebSocket session ended; reconnect scheduled");
            task_metrics.record_reconnect(reason, record);
            tokio::select! { _ = stop.changed() => {}, _ = sleep(delay) => {} }
        }
        drop(raw_tx);
        worker.await??;
        Ok(())
    });
    Ok(TrackHandle {
        name,
        settings,
        metrics,
        task,
    })
}
