use super::{State, accept_message};
use crate::config::{PredictConfig, RestPollingConfig};
use crate::sources::predict::{PredictMarket, protocol};
use crate::{LiveDataFeed, Result, time};
use futures_util::{StreamExt, stream};
use quota::Quota;
use reqwest::{
    Client, StatusCode,
    header::{HeaderMap, HeaderValue},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{HashSet, VecDeque},
    fs::{File, OpenOptions},
    net::{Ipv4Addr, UdpSocket},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep_until},
};

mod quota;
#[cfg(test)]
mod tests;
const TRACK: &str = "predict-rest";
const RETRY: Duration = Duration::from_secs(2);

pub(in crate::application) type Monitor = Arc<Mutex<Health>>;

#[derive(Default, Serialize)]
struct KeyHealth {
    source_ip: Option<Ipv4Addr>,
    requests: u64,
    errors: u64,
    last_response_ns: Option<i64>,
    remaining: Option<u64>,
    disabled: bool,
    in_flight: bool,
}

#[derive(Default, Serialize)]
pub(in crate::application) struct Health {
    pub(super) status: &'static str,
    keys: Vec<KeyHealth>,
    rate_limited: u64,
    timeouts: u64,
    skipped_ticks: u64,
    rest_first: u64,
    ws_first: u64,
    rest_duplicate: u64,
    ws_duplicate: u64,
    stale_drop: u64,
    conflict: u64,
    #[serde(skip)]
    resume: Option<Instant>,
    #[serde(skip)]
    rtt_us: VecDeque<u64>,
    #[serde(skip)]
    waiting_ws: VecDeque<(String, i64, i64)>,
    #[serde(skip)]
    lead_us: VecDeque<u64>,
}

fn sample(series: &mut VecDeque<u64>, value: u64) {
    if series.len() == 1024 {
        series.pop_front();
    }
    series.push_back(value);
}

impl Health {
    pub(in crate::application) fn snapshot(&self) -> Value {
        let mut health = json!(self);
        for (name, values) in [("rtt_us", &self.rtt_us), ("rest_lead_us", &self.lead_us)] {
            if !values.is_empty() {
                let mut sorted: Vec<_> = values.iter().copied().collect();
                sorted.sort_unstable();
                let p = |n: usize| sorted[(sorted.len() * n).div_ceil(100) - 1];
                health[name] =
                    json!({"count": sorted.len(), "p50": p(50), "p95": p(95), "p99": p(99)});
            }
        }
        health["resume_in_ms"] = json!(
            self.resume
                .map(|t| t.saturating_duration_since(Instant::now()).as_millis())
        );
        health
    }

    pub(super) fn book(
        &mut self,
        envelope: &pm_contracts::EventEnvelope,
        accepted: bool,
        conflict: bool,
        stale: bool,
    ) {
        let market = envelope.key.as_str();
        let source = envelope.ts_event_ns;
        let received = envelope.ts_init_ns;
        let track = envelope.ingest_track.as_deref().unwrap_or_default();
        if conflict {
            self.conflict += 1;
            return;
        }
        if track == TRACK && accepted {
            self.rest_first += 1;
            if self.waiting_ws.len() == 128 {
                self.waiting_ws.pop_front();
            }
            self.waiting_ws
                .push_back((market.to_owned(), source, received));
        } else if accepted {
            self.ws_first += 1;
        } else if stale {
            self.stale_drop += 1;
        } else if track == TRACK {
            self.rest_duplicate += 1;
        } else {
            self.ws_duplicate += 1;
            if let Some(i) = self
                .waiting_ws
                .iter()
                .position(|(id, t, _)| id == market && *t == source)
            {
                let (_, _, first) = self.waiting_ws.remove(i).unwrap();
                sample(
                    &mut self.lead_us,
                    received.saturating_sub(first).max(0) as u64 / 1000,
                );
            }
        }
    }
}

struct Slot {
    client: Client,
    source: Option<Ipv4Addr>,
    group: usize,
    disabled: bool,
    retry: Option<Instant>,
}

type Setup<T> = std::result::Result<T, &'static str>;

fn owner_lock(path: &Path) -> Setup<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|_| "lock_unavailable")?;
    file.try_lock().map_err(|_| "pool_in_use")?;
    Ok(file)
}

fn env(name: &str) -> Setup<Option<String>> {
    match std::env::var(name) {
        Ok(s) => Ok(Some(s)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(_) => Err("invalid_environment"),
    }
}

fn slots(
    cfg: &RestPollingConfig,
    keys: &str,
    discovery_key: &str,
    ips: &str,
    per_account: usize,
) -> Setup<Vec<Slot>> {
    let keys: Vec<_> = keys.split(',').map(str::trim).collect();
    let mut seen = HashSet::new();
    if keys.iter().any(|k| {
        k.is_empty() || k.contains(char::is_whitespace) || *k == discovery_key || !seen.insert(*k)
    }) {
        return Err("invalid_or_reused_key");
    }
    if per_account == 0 {
        return Err("invalid_keys_per_account");
    }
    let mut sources = Vec::new();
    if !ips.trim().is_empty() {
        for raw in ips.split(',') {
            let ip: Ipv4Addr = raw.trim().parse().map_err(|_| "invalid_source_ip")?;
            if ip.is_unspecified()
                || ip.is_multicast()
                || ip.is_broadcast()
                || sources.contains(&ip)
            {
                return Err("invalid_source_ip");
            }
            sources.push(ip);
        }
    }
    let mut groups: Vec<_> = (0..keys.len()).collect();
    let mut grouped = HashSet::new();
    for members in &cfg.shared_quota_groups {
        if members.len() < 2
            || members
                .iter()
                .any(|&i| i == 0 || i > keys.len() || !grouped.insert(i))
        {
            return Err("invalid_quota_groups");
        }
        for &i in members {
            groups[i - 1] = members[0] - 1;
        }
    }
    keys.into_iter()
        .enumerate()
        .map(|(index, key)| {
            let source =
                (!sources.is_empty()).then(|| sources[index / per_account % sources.len()]);
            let mut headers = HeaderMap::new();
            let mut key = HeaderValue::from_str(key).map_err(|_| "invalid_key_header")?;
            key.set_sensitive(true);
            headers.insert("x-api-key", key);
            // 每个 Key 独立建池并固定源地址，禁止系统代理或重定向改变出口。
            let client = Client::builder()
                .default_headers(headers)
                .no_proxy()
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none())
                .local_address(source.map(std::net::IpAddr::V4))
                .http1_only()
                .pool_max_idle_per_host(1)
                .timeout(Duration::from_millis(cfg.timeout_ms))
                .build()
                .map_err(|_| "client_init_failed")?;
            Ok(Slot {
                client,
                source,
                group: groups[index],
                disabled: false,
                retry: None,
            })
        })
        .collect()
}

pub(super) struct Pool {
    _lock: File,
    base: String,
    slots: Vec<Slot>,
    quotas: Vec<Quota>,
    cursor: usize,
    interval: Duration,
    health: Monitor,
}

struct Reply {
    key: usize,
    market: PredictMarket,
    epoch: u64,
    elapsed: Duration,
    received: i64,
    result: reqwest::Result<(StatusCode, HeaderMap, Result<Value>)>,
}

async fn fetch(
    client: Client,
    url: String,
    key: usize,
    market: PredictMarket,
    epoch: u64,
) -> Reply {
    let start = Instant::now();
    let mut received = None;
    let result = async {
        let response = client.get(url).send().await?;
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = response.bytes().await;
        // 与 WSS 一样，完整响应到达后立即计时，不把解析、排队时间算入收包时间。
        received = Some((time::now_ns(), start.elapsed()));
        let payload = bytes
            .map_err(crate::Error::Http)
            .and_then(|b| serde_json::from_slice(&b).map_err(crate::Error::Json));
        Ok((status, headers, payload))
    }
    .await;
    let (received, elapsed) = received.unwrap_or_else(|| (time::now_ns(), start.elapsed()));
    Reply {
        key,
        market,
        epoch,
        elapsed,
        received,
        result,
    }
}

impl Pool {
    pub(super) fn open(
        config: &PredictConfig,
        discovery_key: &str,
        health: Monitor,
    ) -> Setup<Self> {
        // 锁独立于 dataDir，避免多个策略实例同时消费同一台机器的行情池。
        let lock = owner_lock(&std::env::temp_dir().join("pm-predict-rest-polling.lock"))?;
        let keys = env("PREDICT_API_KEY_POOL")?.ok_or("missing_keys")?;
        let ips = env("PREDICT_REST_SOURCE_IPS")?.unwrap_or_default();
        let per_account = env("PREDICT_API_KEYS_PER_ACCOUNT")?
            .map_or(Ok(2), |s| s.trim().parse())
            .map_err(|_| "invalid_keys_per_account")?;
        let slots = slots(
            &config.rest_polling,
            &keys,
            discovery_key,
            &ips,
            per_account,
        )?;
        Ok(Self::new(
            lock,
            config.api_base_url.clone(),
            slots,
            Duration::from_millis(config.rest_polling.interval_ms),
            health,
        ))
    }

    fn new(
        lock: File,
        base: String,
        slots: Vec<Slot>,
        interval: Duration,
        health: Monitor,
    ) -> Self {
        let quotas = slots.iter().map(|_| Quota::default()).collect();
        *health.lock().unwrap() = Health {
            status: "waiting_for_ws",
            keys: slots
                .iter()
                .map(|s| KeyHealth {
                    source_ip: s.source,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        Self {
            _lock: lock,
            base,
            slots,
            quotas,
            cursor: 0,
            interval,
            health,
        }
    }

    fn next_slot(&mut self, now: Instant) -> Option<usize> {
        for _ in 0..self.slots.len() {
            let i = self.cursor;
            self.cursor = (i + 1) % self.slots.len();
            let slot = &self.slots[i];
            let quota = &mut self.quotas[slot.group];
            if slot.disabled
                || slot.retry.is_some_and(|t| t > now)
                || quota.busy
                || quota.blocked_until(now).is_some()
            {
                continue;
            }
            quota.reserve(now);
            let mut stats = self.health.lock().unwrap();
            let key = &mut stats.keys[i];
            key.requests += 1;
            key.in_flight = true;
            key.remaining = quota.remaining;
            stats.status = "polling";
            stats.resume = None;
            return Some(i);
        }
        None
    }

    fn pause(&self, status: &'static str, until: Instant) {
        let mut stats = self.health.lock().unwrap();
        if stats.status != status {
            tracing::info!(status, "Predict REST 轮询暂停");
        }
        stats.status = status;
        stats.resume = Some(until);
    }

    fn unavailable_until(&self, now: Instant) -> Instant {
        let mut wake = None;
        for s in self.slots.iter().filter(|s| !s.disabled) {
            let q = &self.quotas[s.group];
            if q.busy {
                self.health.lock().unwrap().skipped_ticks += 1;
                return now + self.interval;
            }
            if let Some(at) = q.blocked_until(now).max(s.retry.filter(|t| *t > now)) {
                wake = Some(wake.map_or(at, |v: Instant| v.min(at)));
            }
        }
        let until = wake.unwrap_or(now + Duration::from_secs(60));
        self.pause(
            if wake.is_some() {
                "waiting_for_budget_or_retry"
            } else {
                "no_valid_keys"
            },
            until,
        );
        until
    }

    // 只读市场详情预热，不消耗盘口的交易额度。指定出口不可用时整池停发。
    async fn warm(&mut self, market: &str) -> bool {
        if self
            .slots
            .iter()
            .filter_map(|s| s.source)
            .any(|ip| UdpSocket::bind((ip, 0)).is_err())
        {
            return false;
        }
        let url = format!("{}/markets/{market}", self.base);
        let checks = self
            .slots
            .iter()
            .enumerate()
            .filter(|(_, s)| !s.disabled)
            .map(|(i, s)| (i, s.client.clone()))
            .collect::<Vec<_>>();
        let mut probes = stream::iter(checks)
            .map(|(i, client)| {
                let url = url.clone();
                async move {
                    let result = async {
                        let response = client
                            .get(url)
                            .timeout(Duration::from_secs(2))
                            .send()
                            .await?;
                        let status = response.status();
                        response.bytes().await?;
                        Ok::<_, reqwest::Error>(status)
                    }
                    .await;
                    (i, result)
                }
            })
            .buffer_unordered(4);
        while let Some((i, result)) = probes.next().await {
            match result {
                Err(_) if self.slots[i].source.is_some() => return false,
                Err(_) => continue,
                Ok(status) => {
                    let mut stats = self.health.lock().unwrap();
                    stats.keys[i].last_response_ns = Some(time::now_ns());
                    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
                        self.slots[i].disabled = true;
                        stats.keys[i].disabled = true;
                        tracing::warn!(key = i + 1, "Predict 行情 Key 预热认证失败");
                    }
                }
            }
        }
        true
    }

    // 无论盘口是否已换场，先结算原请求的额度。只有指定出口发生网络故障才需要整池重新预热。
    fn finish(&mut self, reply: Reply, state: &Mutex<State>, feed: &LiveDataFeed) -> bool {
        let Reply {
            key,
            market,
            epoch,
            elapsed,
            received,
            result,
        } = reply;
        let now = Instant::now();
        let slot = &mut self.slots[key];
        let q = &mut self.quotas[slot.group];
        q.busy = false;
        let mut h = self.health.lock().unwrap();
        h.keys[key].in_flight = false;
        sample(&mut h.rtt_us, elapsed.as_micros() as u64);
        let (status, headers, payload) = match result {
            Ok(response) => response,
            Err(e) => {
                h.keys[key].errors += 1;
                h.timeouts += u64::from(e.is_timeout());
                slot.retry = Some(now + RETRY);
                return slot.source.is_some();
            }
        };
        let limited = status == StatusCode::TOO_MANY_REQUESTS;
        q.observe(&headers, limited, now);
        if !matches!(&payload, Err(crate::Error::Http(_))) {
            h.keys[key].last_response_ns = Some(received);
        }
        h.keys[key].remaining = q.remaining;
        if !status.is_success() || payload.is_err() {
            h.keys[key].errors += 1;
            if limited {
                h.rate_limited += 1;
                tracing::warn!(key = key + 1, "Predict 盘口查询限频");
            } else if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
                slot.disabled = true;
                h.keys[key].disabled = true;
                tracing::warn!(key = key + 1, "Predict 行情 Key 认证失败");
            } else {
                slot.retry = Some(now + RETRY);
            }
            if let Err(crate::Error::Http(e)) = payload {
                h.timeouts += u64::from(e.is_timeout());
                return slot.source.is_some();
            }
            return false;
        }
        drop(h);
        let outcome = (|| -> Result<()> {
            let payload = payload?;
            crate::ensure(
                payload["success"] == true,
                "Predict REST book not successful",
            )?;
            let msg =
                protocol::parse_book(payload, &market, TRACK, received, feed.capture_enabled())?;
            let mut s = state.lock().unwrap();
            if s.epoch == epoch
                && market.active_at(time::now_ns())
                && s.books.is_synced(&market.yes_id)
            {
                accept_message(&mut s, feed, TRACK, received, msg)?;
            }
            Ok(())
        })();
        if outcome.is_err() {
            self.health.lock().unwrap().keys[key].errors += 1;
            slot.retry = Some(now + RETRY);
        }
        false
    }

    pub(super) async fn run(
        mut self,
        state: Arc<Mutex<State>>,
        feed: LiveDataFeed,
        mut stop: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut tasks = JoinSet::new();
        let mut tick = Instant::now();
        let mut needs_warmup = true;
        loop {
            tokio::select! {
                biased;
                _ = stop.changed() => break,
                Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                    if self.finish(result?, &state, &feed) {
                        needs_warmup = true;
                        tick = Instant::now() + RETRY;
                        self.pause("source_unavailable", tick);
                    }
                }
                _ = sleep_until(tick) => {
                    let now = time::now_ns();
                    let active = {
                        let s = state.lock().unwrap();
                        s.markets.iter().find(|m| m.active_at(now) && s.books.is_synced(&m.yes_id))
                            .map(|m| (m.clone(), s.epoch))
                    };
                    let Some((market, epoch)) = active else {
                        tick = Instant::now() + Duration::from_millis(100);
                        self.pause("waiting_for_ws", tick);
                        continue;
                    };
                    if needs_warmup {
                        if !tasks.is_empty() {
                            tick = Instant::now() + self.interval;
                            continue;
                        }
                        let ready = tokio::select! {
                            _ = stop.changed() => break,
                            ok = self.warm(&market.market_id) => ok,
                        };
                        needs_warmup = !ready;
                        tick = Instant::now();
                        if !ready {
                            tick += RETRY;
                            self.pause("source_unavailable", tick);
                        }
                        continue;
                    }
                    let now = Instant::now();
                    if let Some(key) = self.next_slot(now) {
                        let url = format!("{}/markets/{}/orderbook", self.base, market.market_id);
                        tasks.spawn(fetch(self.slots[key].client.clone(), url, key, market, epoch));
                        // 保持固定相位，错过的时点跳过，禁止补发。
                        tick += self.interval;
                        if tick <= now {
                            tick = now + self.interval;
                        }
                    } else {
                        tick = self.unavailable_until(now);
                    }
                }
            }
        }
        tasks.shutdown().await;
        Ok(())
    }
}
