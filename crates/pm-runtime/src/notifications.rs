//! 独立进程消费订单审计流；飞书 I/O 不进入策略线程。
use anyhow::{Context, Result, ensure};
use pm_archive::input::TailCursor;
use serde::Deserializer;
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};

mod economic;
mod timing;
use timing::{PendingOrder, TimingCache};

const CAPACITY: usize = 2048;
const NOTIFICATION_KINDS: &[&str] = &[
    "run_metadata",
    "order_signal",
    "signal_gate",
    "order_dispatch",
    "order",
    "order_transport",
    "fill_fact",
    "order_state",
];
/// 每次请求结束后的默认间隔；失败也不绕过间隔。
pub const SEND_INTERVAL: std::time::Duration = std::time::Duration::from_millis(200);

fn line_kind(line: &[u8]) -> Result<Option<String>> {
    struct KindVisitor;
    impl<'de> Visitor<'de> for KindVisitor {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a JSON object with an optional kind field")
        }

        fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            let mut kind = None;
            while let Some(key) = map.next_key::<String>()? {
                if key == "kind" {
                    kind = Some(map.next_value::<String>()?);
                } else {
                    map.next_value::<IgnoredAny>()?;
                }
            }
            Ok(kind)
        }
    }

    let mut deserializer = serde_json::Deserializer::from_slice(line);
    let kind = deserializer.deserialize_map(KindVisitor)?;
    deserializer.end()?;
    Ok(kind)
}

fn number(v: &Value) -> String {
    let Some(n) = v.as_f64() else {
        return text(v);
    };
    if n == 0.0 {
        return "0".into();
    }
    let scientific = format!("{n:.7e}");
    let n: f64 = scientific.parse().expect("有限 JSON 数字");
    let exponent = n.abs().log10().floor() as i32;
    if !(-4..8).contains(&exponent) {
        let (mantissa, _) = scientific.split_once('e').unwrap();
        format!(
            "{}e{exponent:+03}",
            mantissa.trim_end_matches('0').trim_end_matches('.')
        )
    } else {
        let s = format!(
            "{n:.precision$}",
            precision = (7 - exponent).max(0) as usize
        );
        if s.contains('.') {
            s.trim_end_matches('0').trim_end_matches('.').into()
        } else {
            s
        }
    }
}
fn millis(v: &Value) -> String {
    v.as_f64()
        .map_or_else(|| "-".into(), |n| format!("{:.3}", n / 1e6))
}
fn timestamp(v: &Value) -> String {
    let Some(ns) = v.as_i64() else {
        return "-".into();
    };
    let micros = ns / 1000;
    chrono::DateTime::from_timestamp_micros(micros).map_or_else(
        || "-".into(),
        |t| {
            let f = if micros % 1_000_000 == 0 {
                "%Y-%m-%dT%H:%M:%S+00:00"
            } else {
                "%Y-%m-%dT%H:%M:%S%.6f+00:00"
            };
            t.format(f).to_string()
        },
    )
}
/// 保留 Python _format_signal 的标题、字段名及排列顺序。
pub fn format_signal(row: &Value, i: &Value, id: &str) -> String {
    let m = &row["context"]["market"];
    let p = &row["context"]["pricing"];
    let e = &row["context"]["execution"];
    let b = &row["notification_bbo"];
    let message = format!(
        "[MODEL-LED SIGNAL]\ntime={}\nmarket={} outcome={} reason={}\nclient_order_id={} submission_enabled={}\nsource={} YES_BBO={} x {} / {} x {}\nspot={} price_to_beat={}\nfair={} raw_fair={} yes_fair={}\nrv={} raw_rv={} rv_lag_ms={}\nedge={} raw_edge={} threshold={}\norder={} {} {} @ {} {}\nposition_yes={} position_no={} pending_yes={} pending_no={}\nfree_collateral={} spot_age_ms={} book_age_ms={}",
        timestamp(&row["recorded_at_ns"]),
        text(&i["market_id"]),
        text(&i["outcome"]),
        text(&i["reason"]),
        id,
        text(&row["submission_enabled"]),
        text(&b["source_side"]),
        number(b.get("bid").unwrap_or(&m["yes_bid"])),
        number(&b["bid_qty"]),
        number(b.get("ask").unwrap_or(&m["yes_ask"])),
        number(&b["ask_qty"]),
        number(&m["spot"]),
        number(&m["strike"]),
        number(&i["fair"]),
        number(&i["raw_fair"]),
        number(&p["up_probability"]),
        number(&p["rv_mean"]),
        number(&p["raw_rv_mean"]),
        millis(&p["rv_lag_ns"]),
        number(&i["edge"]),
        number(&i["raw_edge"]),
        number(&i["threshold"]),
        text(&i["side"]),
        number(&i["quantity"]),
        text(&i["outcome"]),
        number(&i["limit_price"]),
        text(&i["time_in_force"]),
        number(&e["yes_position_qty"]),
        number(&e["no_position_qty"]),
        number(&e["pending_yes_qty"]),
        number(&e["pending_no_qty"]),
        number(&e["free_collateral"]),
        millis(&m["spot_age_ns"]),
        millis(m.get("book_age_ns").unwrap_or(&m["book_age_ns"]))
    );
    message + &economic::identity(row)
}
fn format_order(row: &Value, stage: &str, event: &Value, i: &Value) -> String {
    let l = &row["latency"];
    let mut lines = vec![
        "[ORDER EVENT]".into(),
        format!(
            "time={}",
            timestamp(if event.is_null() {
                &row["timestamp_ns"]
            } else {
                &event["ts_init"]
            })
        ),
        format!("event={stage} state={}", text(&row["order_state"])),
        format!(
            "client_order_id={}",
            text(if event.is_null() {
                &row["client_order_id"]
            } else {
                &event["client_order_id"]
            })
        ),
        format!(
            "slug={} direction={}",
            text(&i["market_id"]),
            text(&i["outcome"])
        ),
        format!(
            "order={} quantity={} price={} tif={}",
            text(&i["side"]),
            text(&i["quantity"]),
            text(&i["limit_price"]),
            text(&i["time_in_force"])
        ),
        // 框架 dispatch 不是 HTTP POST 起点，缺失字段不能以其他延迟代替。
        format!(
            "local_to_post_ms={} post_http_ms={} post_to_wss_ms={} server_to_wss_ms={}",
            millis(&l["local_to_post_ns"]),
            millis(&l["post_http_latency_ns"]),
            millis(&l["post_to_wss_receive_ns"]),
            millis(&l["server_to_wss_receive_ns"])
        ),
    ];
    if let Some(source) = l["wss_event"].as_str() {
        lines.push(format!("wss_event={source} server_to_wss_is_estimate=true"));
    }
    if l["post_attempts_ambiguous"] == true {
        lines.push("post_timing=unavailable_multiple_attempts".into());
    }
    if stage.eq_ignore_ascii_case("filled") {
        lines.push(format!(
            "trade_id={} trade_price={} trade_size={}",
            text(&event["trade_id"]),
            text(&event["last_px"]),
            text(&event["last_qty"])
        ));
    }
    if !event["reason"].is_null() {
        lines.push("error=<redacted; consult local audit>".into());
    }
    lines.join("\n") + &economic::identity(row)
}

#[derive(Default, Serialize, Deserialize)]
pub struct NotificationState {
    pub cursor: TailCursor,
    pub pending: VecDeque<String>,
    pub sent: u64,
    pub failures: u64,
    pub last_error: Option<String>,
    seen: VecDeque<String>,
    orders: BTreeMap<String, serde_json::Value>,
    signals: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    timings: TimingCache,
    // 索引为sent+队列位置；兼容旧状态中已格式化的pending字符串。
    #[serde(default)]
    pending_orders: BTreeMap<u64, PendingOrder>,
    #[serde(default)]
    runs: BTreeMap<String, Value>,
    #[serde(default)]
    economic: BTreeMap<String, economic::Notice>,
}

impl NotificationState {
    /// 每次启动丢弃通知积压，仅保留游标和运行身份；不删除原始审计日志。
    pub fn start_from_now(&mut self, input: &std::path::Path) -> Result<pm_archive::input::Tail> {
        *self = Self {
            cursor: std::mem::take(&mut self.cursor),
            runs: std::mem::take(&mut self.runs),
            ..Self::default()
        };
        let mut tail = pm_archive::input::Tail::new(self.cursor.clone());
        while pm_archive::input::exists(input)
            && tail.poll(input, 256 * 1024, |line| {
                if line_kind(line)?.as_deref() == Some("run_metadata") {
                    self.ingest_line(line)?;
                }
                Ok(())
            })? > 0
        {}
        self.cursor = tail.cursor.clone();
        Ok(tail)
    }
    pub fn ingest_line(&mut self, line: &[u8]) -> Result<()> {
        let Some(kind) = line_kind(line)? else {
            return Ok(());
        };
        if !NOTIFICATION_KINDS.contains(&kind.as_str()) {
            return Ok(());
        }
        self.ingest_owned(serde_json::from_slice(line)?)
    }

    pub fn ingest(&mut self, row: &Value) -> Result<()> {
        if !NOTIFICATION_KINDS.contains(&row["kind"].as_str().unwrap_or("")) {
            return Ok(());
        }
        self.ingest_owned(row.clone())
    }

    fn ingest_owned(&mut self, mut row: Value) -> Result<()> {
        let kind = row["kind"].as_str().unwrap_or("").to_owned();
        if kind == "run_metadata" {
            let id = row["run_id"].as_str().context("通知运行身份缺失")?;
            self.runs.insert(
                id.into(),
                json!({"instance":row["instance"],"economic_encoding":row["economic_encoding"]}),
            );
            ensure!(self.runs.len() <= CAPACITY, "通知运行上下文超过上限");
            return Ok(());
        }
        let run = self.runs.get(row["run_id"].as_str().unwrap_or(""));
        if let Some(run) = run {
            row["instance"] = run["instance"].clone();
            if kind == "order" && run["economic_encoding"] == "auxiliary_v1" {
                return Ok(());
            }
        }
        let row = &row;
        if matches!(kind.as_str(), "fill_fact" | "order_state") {
            return self.ingest_economic(row);
        }
        if kind == "order_transport" {
            self.timings.ingest(row)?;
            self.refresh_pending();
            return Ok(());
        }
        if kind == "order_signal" {
            let id = row["decision_id"].as_str().context("信号决策ID缺失")?;
            if self.seen.contains(&format!("signal:{id}:0")) {
                return Ok(());
            }
            let market = &row["context"]["market"];
            if let Some(now) = market["timestamp_ns"].as_i64() {
                // 旧日志可能只有被拦截的信号，没有门禁/发单记录。新轮信号出现后，
                // 已到期市场的未关联上下文不再占用容量；已排队通知和订单上下文保留。
                self.signals.retain(|_, signal| {
                    let previous = &signal["context"]["market"];
                    previous["market_id"] == market["market_id"]
                        || previous["expiry_ns"]
                            .as_i64()
                            .is_none_or(|expiry| expiry > now)
                });
            }
            self.signals.insert(id.into(), row.clone());
            ensure!(self.signals.len() <= CAPACITY, "待关联信号超过上限");
            return Ok(());
        }
        if kind == "signal_gate" {
            // 门禁可能在几毫秒内连续触发；仅保留审计，发单记录与订单回报照常通知。
            if let Some(id) = row["decision_id"].as_str() {
                self.signals.remove(id);
            }
            return Ok(());
        }
        if kind == "order_dispatch" {
            let id = row["client_order_id"].as_str().context("发单订单ID缺失")?;
            if let Some(decision) = row["decision_id"].as_str()
                && self.seen.contains(&format!("signal:{decision}:0"))
            {
                return Ok(());
            }
            let i = &row["intent"];
            self.orders.insert(id.into(), i.clone());
            if self.orders.len() > CAPACITY {
                self.orders.pop_first();
            }
            let decision = row["decision_id"].as_str().context("发单决策ID缺失")?;
            // --from-now 可能恰好跨过信号/发单的边界，缺失现场必须显式显示“-”。
            let signal = self.signals.remove(decision).unwrap_or_else(|| json!({
                "recorded_at_ns":row["timestamp_ns"], "submission_enabled":row["submission_enabled"]
            }));
            self.enqueue(
                format!("signal:{decision}:0"),
                format_signal(&signal, i, id),
            )?;
            // Python 分别报告信号及适配器事件，不制造“提交成功”通知。
            return Ok(());
        } else if kind == "order" {
            let value = &row["event"];
            let (stage, event) = if let Some(t) = value["type"].as_str() {
                (t.trim_start_matches("Order"), value)
            } else {
                let object = value.as_object().context("订单事件对象缺失")?;
                ensure!(object.len() == 1, "订单事件枚举无效");
                let (stage, event) = object.iter().next().unwrap();
                (stage.as_str(), event)
            };
            match stage.to_ascii_lowercase().as_str() {
                "submitted" | "accepted" | "filled" | "canceled" | "cancelled" | "rejected"
                | "denied" | "cancelrejected" | "cancel_rejected" | "expired" | "fillvoided" => {}
                _ => return Ok(()),
            }
            let id = event["client_order_id"]
                .as_str()
                .context("订单回报ID缺失")?;
            let key = if let Some(id) = event["event_id"].as_str() {
                format!("event:{id}")
            } else {
                format!(
                    "{stage}:{id}:{}:{}:{}",
                    event["ts_init"], event["last_qty"], event["last_px"]
                )
            };
            let intent = row
                .get("intent")
                .filter(|i| !i.is_null())
                .cloned()
                .or_else(|| self.orders.get(id).cloned())
                .unwrap_or(Value::Null);
            // 不将第三方reason/HTTP原文转发到群，避免凭据或敏感请求信息泄露。
            let pending = PendingOrder::new(row, stage, event, intent);
            let slot = self.sent + self.pending.len() as u64;
            let previous_len = self.pending.len();
            self.enqueue(key, pending.render(&self.timings))?;
            if self.pending.len() > previous_len {
                self.pending_orders.insert(slot, pending);
            }
            Ok(())
        } else {
            Ok(())
        }
    }
    fn refresh_pending(&mut self) {
        for (&slot, pending) in &self.pending_orders {
            if let Some(message) = slot
                .checked_sub(self.sent)
                .and_then(|index| self.pending.get_mut(index as usize))
            {
                *message = pending.render(&self.timings);
            }
        }
    }
    pub fn front_ready(&self, now_ns: i64) -> bool {
        !self.pending.is_empty()
            && self
                .pending_orders
                .get(&self.sent)
                .is_none_or(|pending| pending.ready(&self.timings, now_ns))
    }
    pub fn acknowledge_front(&mut self) {
        if self.pending.pop_front().is_some() {
            self.pending_orders.remove(&self.sent);
            self.sent += 1;
        }
    }
    fn enqueue(&mut self, key: String, message: String) -> Result<()> {
        if self.seen.contains(&key) {
            return Ok(());
        }
        ensure!(
            self.pending.len() < CAPACITY,
            "飞书通知积压达到上限，保留已持久化进度并退出"
        );
        self.pending.push_back(message);
        self.seen.push_back(key);
        if self.seen.len() > CAPACITY * 2 {
            self.seen.pop_front();
        }
        Ok(())
    }
}

fn text(value: &Value) -> String {
    value.as_str().map(str::to_owned).unwrap_or_else(|| {
        if value.is_null() {
            "-".into()
        } else {
            value.to_string()
        }
    })
}

pub struct FeishuClient {
    url: reqwest::Url,
    client: reqwest::Client,
    next_send: tokio::sync::Mutex<tokio::time::Instant>,
    send_interval: std::time::Duration,
}
impl FeishuClient {
    pub fn new(url: &str) -> Result<Self> {
        Self::with_send_interval(url, SEND_INTERVAL)
    }
    pub fn with_send_interval(url: &str, send_interval: std::time::Duration) -> Result<Self> {
        ensure!(!send_interval.is_zero(), "飞书发送间隔必须大于零");
        let url = reqwest::Url::parse(url).map_err(|_| anyhow::anyhow!("飞书Webhook地址无效"))?;
        ensure!(
            matches!(url.scheme(), "https" | "http"),
            "飞书Webhook协议无效"
        );
        Ok(Self {
            url,
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(5))
                .build()?,
            next_send: tokio::sync::Mutex::new(tokio::time::Instant::now()),
            send_interval,
        })
    }
    pub async fn send(&self, text: &str) -> Result<()> {
        let mut next = self.next_send.lock().await;
        tokio::time::sleep_until(*next).await;
        let result = self.send_request(text).await;
        *next = tokio::time::Instant::now() + self.send_interval;
        result
    }
    async fn send_request(&self, text: &str) -> Result<()> {
        let response = self
            .client
            .post(self.url.clone())
            .json(&json!({"msg_type":"text","content":{"text":text}}))
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("飞书网络请求失败或超时"))?;
        ensure!(
            response.status().is_success(),
            "飞书HTTP状态 {}",
            response.status().as_u16()
        );
        let result: Value = response
            .json()
            .await
            .map_err(|_| anyhow::anyhow!("飞书响应不是JSON"))?;
        let code = result
            .get("code")
            .or_else(|| result.get("StatusCode"))
            .and_then(Value::as_i64)
            .context("飞书响应缺少确认状态")?;
        ensure!(code == 0, "飞书拒绝消息，错误码 {code}");
        Ok(())
    }
}
