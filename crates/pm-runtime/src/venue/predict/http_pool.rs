//! 每个槽位独立复用一条 HTTP/1.1 连接。只有执行事件循环可以改变订单状态。
use super::{execution_config::ExecutionHttpConfig, rate_limit::Route, rest::HTTP_TIMEOUT};
use anyhow::Result;
use reqwest::Client;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Notify;

struct Connection {
    client: Client,
    last_used: Option<Instant>,
    retry_at: Instant,
    failures: u8,
}

struct Pool {
    idle: Mutex<VecDeque<Connection>>,
    capacity: usize,
    changed: Notify,
}

impl Pool {
    fn new(capacity: usize) -> Result<Arc<Self>> {
        let mut idle = VecDeque::with_capacity(capacity);
        for _ in 0..capacity {
            let client = Client::builder()
                .http1_only()
                .pool_max_idle_per_host(1)
                .pool_idle_timeout(Duration::from_secs(90))
                .timeout(HTTP_TIMEOUT)
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|_| anyhow::anyhow!("Predict HTTP slot initialization failed"))?;
            idle.push_back(Connection {
                client,
                last_used: None,
                retry_at: Instant::now(),
                failures: 0,
            });
        }
        Ok(Arc::new(Self {
            idle: Mutex::new(idle),
            capacity,
            changed: Notify::new(),
        }))
    }

    fn take(self: &Arc<Self>, now: Instant, probe: Option<Duration>) -> Option<Lease> {
        let mut idle = self.idle.lock().unwrap();
        let index = if let Some(interval) = probe {
            // 保温不占用多连接池的最后一个空闲槽位。启动预热使用零间隔。
            if !interval.is_zero()
                && self.capacity > 1
                && idle.iter().filter(|s| s.retry_at <= now).nth(1).is_none()
            {
                return None;
            }
            idle.iter().position(|s| {
                s.retry_at <= now
                    && s.last_used
                        .is_none_or(|t| now.saturating_duration_since(t) >= interval)
            })?
        } else {
            // 已用过的槽位优先，同一优先级按归还顺序循环。
            idle.iter()
                .enumerate()
                .filter(|(_, s)| s.retry_at <= now)
                .min_by_key(|(_, s)| s.last_used.is_none())?
                .0
        };
        Some(Lease {
            pool: Arc::clone(self),
            slot: idle.remove(index),
            in_flight: false,
        })
    }

    async fn acquire(self: &Arc<Self>) -> Lease {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let now = Instant::now();
            if let Some(slot) = self.take(now, None) {
                return slot;
            }
            let retry = self.idle.lock().unwrap().iter().map(|s| s.retry_at).min();
            if let Some(t) = retry {
                tokio::select! {
                    _ = changed => (),
                    _ = tokio::time::sleep_until(t.into()) => (),
                }
            } else {
                changed.await;
            }
        }
    }
}

/// 持有到读完响应体。任务取消或超时同样归还槽位。
pub(super) struct Lease {
    pool: Arc<Pool>,
    slot: Option<Connection>,
    in_flight: bool,
}

impl Lease {
    pub(super) fn begin(&mut self) -> &Client {
        self.in_flight = true;
        &self.slot.as_ref().unwrap().client
    }

    pub(super) fn received(&mut self) {
        self.in_flight = false;
        let slot = self.slot.as_mut().unwrap();
        slot.last_used = Some(Instant::now());
        slot.failures = 0;
    }

    fn failed(&mut self) {
        let slot = self.slot.as_mut().unwrap();
        slot.last_used = None;
        slot.retry_at = Instant::now() + Duration::from_millis(250 << slot.failures.min(6));
        slot.failures = slot.failures.saturating_add(1);
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // 包括探测超时、任务取消和响应体中断。未发送的预约直接归还。
        if self.in_flight {
            self.failed();
        }
        self.pool
            .idle
            .lock()
            .unwrap()
            .push_back(self.slot.take().unwrap());
        self.pool.changed.notify_one();
    }
}

pub(super) struct HttpPools {
    submit: Arc<Pool>,
    cancel: Arc<Pool>,
    orders: Arc<Pool>,
    general: Arc<Pool>,
    keep_warm: Option<Duration>,
    next_probe: Mutex<(Instant, usize)>,
}

impl HttpPools {
    pub(super) fn new(cfg: &ExecutionHttpConfig) -> Result<Self> {
        cfg.validate()?;
        Ok(Self {
            submit: Pool::new(cfg.submit_connections)?,
            cancel: Pool::new(cfg.cancel_connections)?,
            orders: Pool::new(cfg.order_query_connections)?,
            general: Pool::new(cfg.general_query_connections)?,
            keep_warm: cfg
                .warmup_enabled
                .then(|| Duration::from_millis(cfg.keep_warm_idle_ms)),
            next_probe: Mutex::new((Instant::now(), 0)),
        })
    }

    fn pool(&self, route: Route, path: &str) -> &Arc<Pool> {
        match route {
            Route::Submit => &self.submit,
            Route::Cancel => &self.cancel,
            Route::TradingRead if path.starts_with("/orders") => &self.orders,
            _ => &self.general,
        }
    }

    pub(super) fn try_write(&self, route: Route) -> Option<Lease> {
        debug_assert!(matches!(route, Route::Submit | Route::Cancel));
        self.pool(route, "").take(Instant::now(), None)
    }

    pub(super) async fn acquire(&self, route: Route, path: &str) -> Lease {
        self.pool(route, path).acquire().await
    }

    fn hot(&self) -> [&Arc<Pool>; 3] {
        [&self.cancel, &self.submit, &self.orders]
    }

    pub(super) fn startup(&self) -> Vec<Lease> {
        let mut slots = Vec::new();
        if self.keep_warm.is_some() {
            for pool in self.hot() {
                while let Some(slot) = pool.take(Instant::now(), Some(Duration::ZERO)) {
                    slots.push(slot);
                }
            }
        }
        slots
    }

    pub(super) fn next_probe(&self, now: Instant) -> Option<Lease> {
        let interval = self.keep_warm?;
        let mut cursor = self.next_probe.lock().unwrap();
        if now < cursor.0 {
            return None;
        }
        let hot = self.hot();
        let size: usize = hot.iter().map(|p| p.capacity).sum();
        for _ in 0..hot.len() {
            let pool = hot[cursor.1];
            cursor.1 = (cursor.1 + 1) % hot.len();
            if let Some(slot) = pool.take(now, Some(interval)) {
                cursor.0 = now + interval / size as u32;
                return Some(slot);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_slot_cools_down_and_cancelled_requests_release_their_slot() {
        let pool = Pool::new(2).unwrap();
        let mut first = pool.acquire().await;
        let other = pool.acquire().await;
        assert!(pool.take(Instant::now(), None).is_none());
        first.begin();
        drop(first);
        let retry = pool.idle.lock().unwrap()[0].retry_at;
        assert!(pool.take(retry - Duration::from_millis(1), None).is_none());
        let mut recovered = pool.take(retry, None).unwrap();
        assert_eq!(recovered.slot.as_ref().unwrap().failures, 1);
        recovered.received();
        drop(recovered);
        drop(other);
        let warm = pool.take(retry, None).unwrap();
        assert!(warm.slot.as_ref().unwrap().last_used.is_some());
        assert_eq!(warm.slot.as_ref().unwrap().failures, 0);
        assert!(pool.take(retry, Some(Duration::from_secs(1))).is_none());
    }

    #[test]
    fn warmup_is_staggered_and_config_is_bounded() {
        let mut cfg: ExecutionHttpConfig =
            serde_json::from_str(r#"{"submitConnections":2}"#).unwrap();
        let pools = HttpPools::new(&cfg).unwrap();
        let mut startup = pools.startup();
        assert_eq!(startup.len(), 8);
        for s in &mut startup {
            s.received();
        }
        drop(startup);
        let now = Instant::now();
        assert!(pools.next_probe(now).is_none());
        let idle = now + Duration::from_secs(16);
        let probe = pools.next_probe(idle).unwrap();
        assert!(pools.next_probe(idle).is_none());
        assert!(pools.next_probe(idle + Duration::from_secs(2)).is_some());
        drop(probe);
        cfg.warmup_enabled = false;
        let pools = HttpPools::new(&cfg).unwrap();
        assert!(pools.startup().is_empty() && pools.next_probe(idle).is_none());
        cfg.keep_warm_idle_ms = 0;
        assert!(cfg.validate().is_err());
        cfg.keep_warm_idle_ms = 15_000;
        for n in [0, 33] {
            cfg.cancel_connections = n;
            assert!(cfg.validate().is_err());
        }
    }
}
