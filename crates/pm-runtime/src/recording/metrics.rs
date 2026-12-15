use super::RecorderHealth;
use pm_nautilus::metrics::MetricsSnapshot;
use serde::Serialize;
use serde_json::Value;

/// 节点只复制统计快照；直方图字段的 JSON 序列化由现有记录线程执行。
#[derive(Serialize)]
pub(crate) struct MetricsRecord {
    pub schema_version: u32,
    pub kind: &'static str,
    pub run_id: String,
    pub timestamp_ns: i64,
    pub window_start_ns: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime: Option<MetricsSnapshot>,
    pub interval: Option<MetricsIntervalRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bridge_metrics: Option<MetricsSnapshot>,
    pub bridge_health: Value,
    pub input_health: Value,
    pub transport: Value,
    pub rv_worker: Option<Value>,
    pub model: pm_models::rv::RvDiagnosticSnapshot,
    pub recorder: Option<RecorderHealth>,
    pub markets: Vec<MarketMetricsRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audit_sequence: Option<u64>,
}

impl MetricsRecord {
    pub(super) fn compact_periodic(&mut self) {
        // 网页与评价使用 interval；完整累计统计只在运行结束时保留一次。
        if self.kind != "metrics_final" {
            self.runtime = None;
            self.bridge_metrics = None;
            self.markets.clear();
        }
    }
}

#[derive(Serialize)]
pub(crate) struct MarketMetricsRecord {
    pub market_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<MetricsSnapshot>,
    pub execution: pm_contracts::ExecutionSnapshot,
    pub opening_allowed: bool,
    pub execution_ready: bool,
    pub unavailable_since_ns: Option<i64>,
    pub last_valid_decision_ns: Option<i64>,
    pub reason: Option<&'static str>,
}

#[derive(Serialize)]
pub(crate) struct MetricsIntervalRecord {
    pub start_ns: i64,
    pub end_ns: i64,
    pub runtime: MetricsSnapshot,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub inputs: std::collections::BTreeMap<String, MetricsSnapshot>,
    pub bridge: MetricsSnapshot,
    pub markets: Vec<PeriodMarketMetricsRecord>,
}

#[derive(Serialize)]
pub(crate) struct PeriodMarketMetricsRecord {
    pub market_id: String,
    pub metrics: MetricsSnapshot,
}
impl PeriodMarketMetricsRecord {
    #[cfg(test)]
    pub fn has_activity(&self) -> bool {
        self.metrics.counters.values().any(|count| *count != 0)
            || self
                .metrics
                .durations
                .values()
                .any(|summary| summary.count != 0)
    }
}

#[derive(Serialize)]
pub(crate) struct MarketFinalRecord {
    pub schema_version: u32,
    pub kind: &'static str,
    pub run_id: String,
    pub market_id: String,
    pub timestamp_ns: i64,
    pub metrics: MetricsSnapshot,
    pub execution: pm_contracts::ExecutionSnapshot,
    pub interval: MarketFinalInterval,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audit_sequence: Option<u64>,
}
#[derive(Serialize)]
pub(crate) struct MarketFinalInterval {
    pub start_ns: i64,
    pub end_ns: i64,
    pub metrics: MetricsSnapshot,
}

/// 不写文件时也在后台展开直方图；有界队列避免慢日志拖住策略线程。
#[cfg(test)]
pub(crate) struct MetricsLogger {
    sender: Option<std::sync::mpsc::SyncSender<super::Record>>,
    thread: Option<std::thread::JoinHandle<usize>>,
}
#[cfg(test)]
impl MetricsLogger {
    pub fn start(capacity: usize) -> anyhow::Result<Self> {
        let (sender, receiver) = std::sync::mpsc::sync_channel::<super::Record>(capacity);
        let thread = std::thread::Builder::new()
            .name("pm-metrics-log".into())
            .spawn(move || {
                let mut written = 0;
                while let Ok(row) = receiver.recv() {
                    let row = serde_json::to_string(&row).expect("运行统计可以序列化");
                    tracing::info!(summary=%row, "运行统计");
                    written += 1;
                }
                written
            })?;
        Ok(Self {
            sender: Some(sender),
            thread: Some(thread),
        })
    }
    pub(crate) fn record(&self, mut row: super::Record, final_summary: bool) -> bool {
        if let super::Record::Metrics(metrics) = &mut row {
            metrics.compact_periodic();
        }
        let Some(sender) = &self.sender else {
            return false;
        };
        if final_summary {
            sender.send(row).is_ok()
        } else {
            sender.try_send(row).is_ok()
        }
    }
    pub fn close(&mut self) -> anyhow::Result<usize> {
        self.sender.take();
        match self.thread.take() {
            Some(thread) => thread
                .join()
                .map_err(|_| anyhow::anyhow!("统计日志线程异常退出")),
            None => Ok(0),
        }
    }
}
#[cfg(test)]
impl Drop for MetricsLogger {
    fn drop(&mut self) {
        if let Err(error) = self.close() {
            tracing::error!(%error, "统计日志关闭失败");
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/recording_metrics.rs"]
mod tests;
