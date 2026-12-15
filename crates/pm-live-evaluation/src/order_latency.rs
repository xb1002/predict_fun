//! 订单传输事实的离线派生。只在后台/监控消费，不进入策略热路径。
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Stamp {
    pub wall_ns: i64,
    pub mono_ns: u64,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Fact {
    pub stage: String,
    pub venue_order_id: String,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub request_id: u64,
    pub operation: String,
    pub stamp: Stamp,
    #[serde(default)]
    pub outcome: Option<String>,
    #[serde(default)]
    pub duration_ns: Option<u64>,
    #[serde(default)]
    pub server_ns: Option<i64>,
    #[serde(default)]
    pub timestamp_source: Option<String>,
    #[serde(default)]
    pub size_matched: Option<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct Sample {
    pub name: String,
    pub key: String,
    pub ns: u64,
}
#[derive(Default, Debug, Serialize)]
pub struct Derived {
    pub samples: Vec<Sample>,
    pub counts: BTreeMap<String, u64>,
    /// 跨时钟的有符号原始差值用于审计；异常不能截成0再参与分位数。
    pub cross_clock_raw: BTreeMap<String, i64>,
}
impl Derived {
    fn sample(&mut self, name: impl Into<String>, key: impl Into<String>, ns: Option<u64>) {
        if let Some(ns) = ns {
            self.samples.push(Sample {
                name: name.into(),
                key: key.into(),
                ns,
            });
        }
    }
    fn count(&mut self, name: impl Into<String>) {
        *self.counts.entry(name.into()).or_default() += 1;
    }
    fn flag(&mut self, name: impl Into<String>) {
        self.counts.insert(name.into(), 1);
    }
}
pub fn derive(facts: &[Fact], ready: Option<&Fact>) -> Derived {
    derive_with_attempt_counts(facts, ready, &BTreeMap::new())
}
/// 磁盘消费者可只载入当前尝试和首次事件，完整尝试数量由索引提供。
pub fn derive_with_attempt_counts(
    facts: &[Fact],
    ready: Option<&Fact>,
    attempt_counts: &BTreeMap<String, u64>,
) -> Derived {
    let mut out = Derived::default();
    let first = |stage: &str, op: &str| {
        facts
            .iter()
            .filter(|f| f.stage == stage && f.operation == op)
            .min_by_key(|f| f.stamp.mono_ns)
    };
    let signed = facts
        .iter()
        .find(|f| f.stage == "link")
        .and_then(|f| f.duration_ns);
    out.sample("adapter_signed_prepare", "order", signed);
    for op in ["submit", "cancel"] {
        let mut requests: Vec<_> = facts
            .iter()
            .filter(|f| f.stage == "http_start" && f.operation == op)
            .collect();
        requests.sort_by_key(|f| f.stamp.mono_ns);
        requests.dedup_by_key(|f| f.request_id);
        let attempts = attempt_counts
            .get(op)
            .copied()
            .unwrap_or(requests.len() as u64);
        out.counts.insert(format!("{op}_requests"), attempts);
        for request in &requests {
            let end = facts.iter().find(|f| {
                f.stage == "http_end" && f.request_id == request.request_id && f.operation == op
            });
            if let Some(end) = end {
                let key = request.request_id.to_string();
                let ns = end.stamp.mono_ns.checked_sub(request.stamp.mono_ns);
                out.sample(format!("{op}_http_roundtrip"), &key, ns);
                out.count(format!(
                    "{op}_{}",
                    end.outcome.as_deref().unwrap_or("unknown")
                ));
                let result = facts.iter().find(|f| {
                    f.stage == "http_result"
                        && f.request_id == request.request_id
                        && f.operation == op
                });
                let group = result
                    .and_then(|f| f.outcome.as_deref())
                    .or(end.outcome.as_deref())
                    .unwrap_or("unknown");
                out.sample(format!("{op}_http_{group}"), key, ns);
                if let Some(result) = result {
                    out.count(format!(
                        "{op}_result_{}",
                        result.outcome.as_deref().unwrap_or("unknown")
                    ));
                }
            } else {
                out.count(format!("{op}_http_pending"));
            }
        }
        let Some(ws) = first("ws", op) else {
            if !requests.is_empty() {
                out.count(format!("{op}_ws_unavailable"));
            }
            continue;
        };
        out.count(format!("{op}_ws_received"));
        let server = ws
            .server_ns
            .filter(|_| ws.timestamp_source.as_deref() == Some("ws_server_ms"));
        let clock_consistent = requests.first().is_none_or(|start| {
            let wall = ws.stamp.wall_ns as i128 - start.stamp.wall_ns as i128;
            let mono = ws.stamp.mono_ns as i128 - start.stamp.mono_ns as i128;
            (wall - mono).abs() <= 1_000_000
        });
        if let Some(server) = server {
            if let Some(raw) = ws.stamp.wall_ns.checked_sub(server) {
                out.cross_clock_raw
                    .insert(format!("{op}_server_to_ws_estimate"), raw);
                if clock_consistent {
                    out.sample(
                        format!("{op}_server_to_ws_estimate"),
                        "order",
                        u64::try_from(raw).ok(),
                    );
                }
                if raw < 0 || !clock_consistent {
                    out.flag(format!("{op}_clock_invalid"));
                }
            } else {
                out.flag(format!("{op}_clock_invalid"));
            }
        } else {
            out.count(format!("{op}_server_time_unavailable"));
        }
        if let Some(start) = requests.first() {
            if op == "cancel" {
                out.sample(
                    "cancel_first_request_to_ws",
                    "order",
                    ws.stamp.mono_ns.checked_sub(start.stamp.mono_ns),
                );
            }
            if attempts == 1 {
                out.sample(
                    format!("{op}_request_to_ws"),
                    "order",
                    ws.stamp.mono_ns.checked_sub(start.stamp.mono_ns),
                );
                if let Some(server) = server {
                    let raw = server.checked_sub(start.stamp.wall_ns);
                    if let Some(raw) = raw {
                        out.cross_clock_raw
                            .insert(format!("{op}_request_to_server_estimate"), raw);
                    }
                    // 检查本机墙钟跳变；服务器偏差仍未知，结果始终标注为估算。
                    let wall = ws.stamp.wall_ns as i128 - start.stamp.wall_ns as i128;
                    let mono = ws.stamp.mono_ns as i128 - start.stamp.mono_ns as i128;
                    if (wall - mono).abs() <= 1_000_000 && ws.stamp.wall_ns >= server {
                        out.sample(
                            format!("{op}_request_to_server_estimate"),
                            "order",
                            raw.and_then(|n| u64::try_from(n).ok()),
                        );
                    } else {
                        out.flag(format!("{op}_clock_invalid"));
                    }
                    if raw.is_none_or(|n| n < 0) {
                        out.flag(format!("{op}_clock_invalid"));
                    }
                }
            } else {
                out.count(format!("{op}_request_correlation_ambiguous"));
            }
            if op == "submit"
                && let Some(ready) = ready
            {
                out.sample(
                    "ready_to_submit_http",
                    "order",
                    start.stamp.mono_ns.checked_sub(ready.stamp.mono_ns),
                );
            }
        }
        if let Some(callback) = first("callback", op) {
            // HTTP与WS竞争时，仅统计能明确属于WS先到的首次回调。
            let http_before = facts.iter().any(|f| {
                f.stage == "http_end"
                    && f.operation == op
                    && f.stamp.mono_ns <= callback.stamp.mono_ns
            });
            if !http_before {
                out.sample(
                    format!("{op}_ws_to_callback"),
                    "order",
                    callback.stamp.mono_ns.checked_sub(ws.stamp.mono_ns),
                );
            }
        }
    }
    // 独立于PLACEMENT是否存在：HTTP Accepted/Matched及已成交UPDATE都可能触发回执即撤。
    let http_ack = facts
        .iter()
        .filter(|f| {
            f.stage == "http_result"
                && f.operation == "submit"
                && matches!(f.outcome.as_deref(), Some("accepted" | "matched"))
        })
        .filter_map(|result| {
            facts
                .iter()
                .find(|f| f.stage == "http_end" && f.request_id == result.request_id)
        })
        .map(|f| f.stamp.mono_ns);
    let ws_ack = facts
        .iter()
        .filter(|f| {
            f.stage == "ws"
                && (f.operation == "submit"
                    || (f.operation == "update"
                        && f.size_matched
                            .as_deref()
                            .and_then(|s| s.parse::<f64>().ok())
                            .is_some_and(|n| n > 0.0)))
        })
        .map(|f| f.stamp.mono_ns);
    if let (Some(ack), Some(cancel)) = (http_ack.chain(ws_ack).min(), first("http_start", "cancel"))
    {
        out.sample(
            "ack_receive_to_cancel_http",
            "order",
            cancel.stamp.mono_ns.checked_sub(ack),
        );
    }
    // 即使PLACEMENT缺失，订单准备→POST依然有效。
    if !out.samples.iter().any(|s| s.name == "ready_to_submit_http")
        && let (Some(ready), Some(start)) = (ready, first("http_start", "submit"))
    {
        out.sample(
            "ready_to_submit_http",
            "order",
            start.stamp.mono_ns.checked_sub(ready.stamp.mono_ns),
        );
    }
    out
}
