//! 在通知进程关联传输事实；不使用策略回调时间冒充网络接收时间。
use super::{CAPACITY, format_order};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Stamp {
    wall_ns: i64,
    mono_ns: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Fact {
    stage: String,
    venue_order_id: String,
    #[serde(default)]
    client_order_id: Option<String>,
    #[serde(default)]
    request_id: u64,
    operation: String,
    stamp: Stamp,
    #[serde(default)]
    local_to_post_ns: Option<u64>,
    #[serde(default)]
    server_ns: Option<i64>,
    #[serde(default)]
    timestamp_source: Option<String>,
    #[serde(default)]
    event_type: Option<String>,
    #[serde(default)]
    trade_id: Option<String>,
    #[serde(default)]
    fill_trade_id: Option<String>,
    #[serde(default)]
    status: Value,
}

#[derive(Default, Deserialize, Serialize)]
struct OrderTiming {
    request_id: Option<u64>,
    multiple_requests: bool,
    start: Option<Stamp>,
    end: Option<Stamp>,
    local_to_post_ns: Option<u64>,
    ws: VecDeque<Fact>,
}

#[derive(Default, Deserialize, Serialize)]
pub(super) struct TimingCache {
    orders: BTreeMap<String, OrderTiming>,
    links: BTreeMap<String, String>,
    insertion_order: VecDeque<String>,
    ws_count: usize,
}

fn key(run: &str, id: &str) -> String {
    serde_json::to_string(&(run, id)).expect("运行与订单ID可序列化")
}

impl TimingCache {
    pub fn ingest(&mut self, row: &Value) -> Result<()> {
        if !matches!(
            row["transport"]["stage"].as_str(),
            Some("link" | "http_start" | "http_end" | "ws" | "ws_trade")
        ) {
            return Ok(());
        }
        let fact: Fact = serde_json::from_value(row["transport"].clone())?;
        let run = row["run_id"].as_str().unwrap_or("");
        let order_key = key(run, &fact.venue_order_id);
        if !self.orders.contains_key(&order_key) {
            self.insertion_order.push_back(order_key.clone());
            if self.orders.len() == CAPACITY {
                let oldest = self.insertion_order.pop_front().expect("缓存顺序存在");
                if let Some(order) = self.orders.remove(&oldest) {
                    self.ws_count -= order.ws.len();
                }
                self.links.retain(|_, venue| venue != &oldest);
            }
        }
        if let Some(client) = &fact.client_order_id {
            self.links.insert(key(run, client), order_key.clone());
            if self.links.len() > CAPACITY {
                self.links.pop_first();
            }
        }
        let order = self.orders.entry(order_key).or_default();
        match fact.stage.as_str() {
            "http_start" | "http_end" if fact.operation == "submit" => {
                // HTTP与WS乱序仍可关联；多次POST不能把任意一次冒充唯一请求。
                if let Some(request) = order.request_id {
                    order.multiple_requests |= request != fact.request_id;
                } else {
                    order.request_id = Some(fact.request_id);
                }
                if !order.multiple_requests {
                    if fact.stage == "http_start" {
                        order.local_to_post_ns = fact.local_to_post_ns;
                        order.start = Some(fact.stamp);
                    } else {
                        order.end = Some(fact.stamp);
                    }
                }
            }
            "ws" | "ws_trade" => {
                if let Some(previous) = order.ws.iter_mut().find(|previous| {
                    previous.stage == fact.stage
                        && previous.operation == fact.operation
                        && previous.trade_id == fact.trade_id
                        && previous.status == fact.status
                }) {
                    if fact.stamp.mono_ns < previous.stamp.mono_ns {
                        *previous = fact;
                    }
                } else {
                    if order.ws.len() == 128 {
                        order.ws.pop_front();
                        self.ws_count -= 1;
                    }
                    order.ws.push_back(fact);
                    self.ws_count += 1;
                }
            }
            _ => {}
        }
        // 总量限制优先于单单上限，避免部分成交记录与历史订单数相乘膨胀。
        while self.ws_count > 4096 {
            for oldest in &self.insertion_order {
                let order = self.orders.get_mut(oldest).expect("缓存订单存在");
                if order.ws.pop_front().is_some() {
                    self.ws_count -= 1;
                    break;
                }
            }
        }
        Ok(())
    }

    fn latency(&self, pending: &PendingOrder) -> Value {
        let mut latency = pending.latency.as_object().cloned().unwrap_or_default();
        let venue = pending.event["venue_order_id"].as_str();
        let direct_key = venue.map(|venue| key(&pending.run_id, venue));
        let order_key = direct_key.as_ref().or_else(|| {
            self.links.get(&key(
                &pending.run_id,
                pending.event["client_order_id"].as_str().unwrap_or(""),
            ))
        });
        let Some(order) = order_key.and_then(|k| self.orders.get(k)) else {
            return Value::Object(latency);
        };
        let mut set = |name: &str, ns: Option<u64>| {
            latency.insert(name.into(), ns.map_or(Value::Null, Value::from));
        };
        set(
            "local_to_post_ns",
            (!order.multiple_requests)
                .then_some(order.local_to_post_ns)
                .flatten(),
        );
        let http = order
            .start
            .as_ref()
            .zip(order.end.as_ref())
            .and_then(|(start, end)| end.mono_ns.checked_sub(start.mono_ns));
        set(
            "post_http_latency_ns",
            (!order.multiple_requests).then_some(http).flatten(),
        );
        let matching: Vec<_> = order
            .ws
            .iter()
            .filter(|fact| match pending.stage.to_ascii_lowercase().as_str() {
                "accepted" => fact.stage == "ws" && fact.operation == "submit",
                "canceled" | "cancelled" => fact.stage == "ws" && fact.operation == "cancel",
                "filled" => {
                    fact.stage == "ws_trade"
                        && matches!(
                            fact.status.as_str(),
                            Some("MATCHED" | "MINED" | "CONFIRMED")
                        )
                        && pending.event["trade_id"]
                            .as_str()
                            .is_some_and(|id| fact.fill_trade_id.as_deref() == Some(id))
                }
                _ => false,
            })
            .collect();
        // maker复合ID碰撞时不挑选任意一个成交。
        let ambiguous_trade = matching
            .windows(2)
            .any(|pair| pair[0].trade_id != pair[1].trade_id);
        let ws = (!ambiguous_trade)
            .then(|| matching.iter().min_by_key(|f| f.stamp.mono_ns))
            .flatten();
        let to_ws = ws.and_then(|ws| {
            order
                .start
                .as_ref()
                .and_then(|start| ws.stamp.mono_ns.checked_sub(start.mono_ns))
        });
        set(
            "post_to_wss_receive_ns",
            (!order.multiple_requests).then_some(to_ws).flatten(),
        );
        let server_to_ws = ws.and_then(|ws| {
            let server = ws
                .server_ns
                .filter(|_| ws.timestamp_source.as_deref() == Some("ws_server_ms"))?;
            if let Some(start) = &order.start {
                let wall = i128::from(ws.stamp.wall_ns) - i128::from(start.wall_ns);
                let mono = i128::from(ws.stamp.mono_ns) - i128::from(start.mono_ns);
                if (wall - mono).abs() > 1_000_000 {
                    return None;
                }
            }
            u64::try_from(ws.stamp.wall_ns.checked_sub(server)?).ok()
        });
        set("server_to_wss_receive_ns", server_to_ws);
        if let Some(ws) = ws {
            latency.insert("wss_event".into(), json!(ws.event_type));
        }
        if order.multiple_requests {
            latency.insert("post_attempts_ambiguous".into(), Value::Bool(true));
        }
        Value::Object(latency)
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct PendingOrder {
    run_id: String,
    stage: String,
    event: Value,
    intent: Value,
    latency: Value,
    order_state: Value,
    queued_at_ns: i64,
    #[serde(default)]
    instance: Value,
}

impl PendingOrder {
    pub fn new(row: &Value, stage: &str, event: &Value, intent: Value) -> Self {
        let mut safe_event = serde_json::Map::new();
        for field in [
            "client_order_id",
            "venue_order_id",
            "ts_init",
            "trade_id",
            "last_px",
            "last_qty",
        ] {
            safe_event.insert(field.into(), event[field].clone());
        }
        if !event["reason"].is_null() {
            safe_event.insert("reason".into(), json!("<redacted>"));
        }
        Self {
            run_id: row["run_id"].as_str().unwrap_or("").into(),
            stage: stage.into(),
            event: Value::Object(safe_event),
            intent,
            latency: row["latency"].clone(),
            order_state: row["order_state"].clone(),
            queued_at_ns: pm_market_data::time::now_ns(),
            instance: row["instance"].clone(),
        }
    }

    pub fn render(&self, cache: &TimingCache) -> String {
        let latency = cache.latency(self);
        format_order(
            &json!({"order_state":self.order_state,"latency":latency,"instance":self.instance}),
            &self.stage,
            &self.event,
            &self.intent,
        )
    }

    pub fn ready(&self, cache: &TimingCache, now: i64) -> bool {
        // 只延后通知，不延后交易；不同后台队列乱序时最多等500ms再发送缺失占位。
        if now.saturating_sub(self.queued_at_ns) >= 500_000_000 {
            return true;
        }
        let latency = cache.latency(self);
        [
            "local_to_post_ns",
            "post_http_latency_ns",
            "post_to_wss_receive_ns",
            "server_to_wss_receive_ns",
        ]
        .iter()
        .all(|field| latency[field].is_number())
    }
}
