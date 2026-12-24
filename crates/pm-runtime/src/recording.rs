use crate::config::StrategyRecordingConfig;
use anyhow::{Context, Result, bail};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{BufWriter, Write},
    path::Path,
    sync::{Arc, Condvar, Mutex},
    thread::JoinHandle,
    time::{Duration, Instant},
};

mod metrics;
pub(crate) use metrics::{
    MarketFinalInterval, MarketFinalRecord, MetricsIntervalRecord, MetricsRecord,
};

#[derive(Clone, serde::Serialize)]
pub(crate) struct DecisionRecord {
    pub schema_version: u32,
    pub kind: &'static str,
    pub run_id: String,
    pub decision_id: Option<String>,
    pub evaluation_sequence: u64,
    pub recorded_at_ns: i64,
    pub evaluation_started_ns: i64,
    pub decision_completed_ns: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub book_timestamp_ns: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub book_age_ns: Option<i64>,
    pub context: pm_contracts::DecisionContext,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notification_bbo: Option<pm_nautilus::snapshot::NotificationBbo>,
    pub intents: Vec<pm_contracts::TradeIntent>,
    pub no_trade_reason: Option<&'static str>,
    pub submission_enabled: bool,
    pub parameter_revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audit_sequence: Option<u64>,
}
#[derive(serde::Serialize)]
#[serde(untagged)]
pub(crate) enum Record {
    Json(serde_json::Value),
    Decision(Box<DecisionRecord>),
    EvaluationQuote(Box<EvaluationQuoteRecord>),
    Metrics(Box<MetricsRecord>),
    MarketFinal(Box<MarketFinalRecord>),
}
#[derive(serde::Serialize)]
pub(crate) struct EvaluationQuoteRecord {
    pub schema_version: u32,
    pub kind: &'static str,
    pub run_id: String,
    pub market_id: String,
    pub timestamp_ns: i64,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub complete: bool,
    pub interval_ms: u64,
    #[serde(skip_serializing_if = "is_zero")]
    pub audit_sequence: u64,
}
fn is_zero(value: &u64) -> bool {
    *value == 0
}
fn write_record(writer: &mut impl Write, record: &Record) -> Result<()> {
    if let Record::Decision(decision) = record
        && decision.kind == "decision"
    {
        // 普通评价样本不复制账户状态及定价诊断；真实下单信号仍保留完整上下文。
        let mut value = serde_json::to_value(decision)?;
        value["context"]["execution"]
            .as_object_mut()
            .context("execution context missing")?
            .retain(|key, _| key == "timestamp_ns");
        value["context"]["pricing"]
            .as_object_mut()
            .context("pricing context missing")?
            .retain(|key, _| {
                matches!(
                    key.as_str(),
                    "up_probability"
                        | "base_up_probability"
                        | "raw_up_probability"
                        | "rv_mean"
                        | "raw_rv_mean"
                        | "rv_timestamp_ns"
                )
            });
        serde_json::to_writer(writer, &value)?;
    } else {
        serde_json::to_writer(writer, record)?;
    }
    Ok(())
}
impl Record {
    fn audit_sequence(&self) -> Option<u64> {
        match self {
            Self::Json(value) => value["audit_sequence"].as_u64(),
            Self::Decision(value) => value.audit_sequence,
            Self::EvaluationQuote(value) => {
                (value.audit_sequence > 0).then_some(value.audit_sequence)
            }
            Self::Metrics(value) => value.audit_sequence,
            Self::MarketFinal(value) => value.audit_sequence,
        }
    }
}

#[derive(Default)]
struct Queues {
    compact_signal_gates: bool,
    signal_gate_bucket: Option<i64>,
    signal_gates: BTreeMap<String, serde_json::Value>,
    gap_start_ns: Option<i64>,
    gap_end_ns: Option<i64>,
    normal: VecDeque<Record>,
    critical: VecDeque<Record>,
    telemetry: VecDeque<Record>,
    telemetry_dropped: u64,
    // 切换定价来源时可先写出上一桶，保留桶号防止迟到事件重复写出。
    sampled: BTreeMap<String, (i64, i64, Option<Record>)>,
    decisions_seen: u64,
    decisions_coalesced: u64,
    decisions_dropped: u64,
    decisions_written: u64,
    signals_accepted: u64,
    closing: bool,
    failed: bool,
    dropped: u64,
    coalesced: u64,
    critical_failures: u64,
    critical_accepted: u64,
    critical_written: u64,
    critical_persisted: u64,
    written: u64,
    persisted: u64,
    normal_high_water: usize,
    critical_high_water: usize,
    error: Option<String>,
    metrics: pm_nautilus::metrics::Metrics,
}
#[derive(serde::Serialize)]
pub struct RecorderHealth {
    pub signal_gate_groups_pending: usize,
    pub gap_start_ns: Option<i64>,
    pub gap_end_ns: Option<i64>,
    pub evaluation: Option<Box<RecorderHealth>>,
    pub telemetry_depth: usize,
    pub telemetry_dropped: u64,
    pub decisions_seen: u64,
    pub decisions_coalesced: u64,
    pub decisions_dropped: u64,
    pub decisions_pending: usize,
    pub decisions_written: u64,
    pub signals_accepted: u64,
    pub normal_depth: usize,
    pub critical_depth: usize,
    pub sampled_depth: usize,
    pub normal_high_water: usize,
    pub critical_high_water: usize,
    pub diagnostic_dropped: u64,
    pub sampled_coalesced: u64,
    pub critical_failures: u64,
    pub critical_accepted_sequence: u64,
    pub critical_written_sequence: u64,
    pub critical_persisted_sequence: u64,
    pub written: u64,
    pub persisted: u64,
    pub closing: bool,
    pub writer_failed: bool,
    pub error: Option<String>,
    pub metrics: pm_nautilus::metrics::MetricsSnapshot,
}
pub struct Recorder {
    evaluation: Option<Box<Recorder>>,
    queues: Arc<(Mutex<Queues>, Condvar)>,
    config: StrategyRecordingConfig,
    thread: Option<JoinHandle<Result<()>>>,
}
impl Recorder {
    pub fn start(path: impl AsRef<Path>) -> Result<Self> {
        Self::start_with_config(path, StrategyRecordingConfig::default())
    }
    pub fn start_with_config(
        path: impl AsRef<Path>,
        config: StrategyRecordingConfig,
    ) -> Result<Self> {
        config.validate()?;
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = pm_archive::stream::SegmentedWriter::resume(
            path,
            config.segment_bytes,
            Duration::from_secs(config.segment_seconds),
        )?;
        let isolated = config.enabled;
        let mut recorder = Self::start_sink(file, config.clone());
        if isolated {
            let evaluation = pm_archive::stream::SegmentedWriter::resume(
                &pm_archive::input::evaluation_path(path),
                config.segment_bytes,
                Duration::from_secs(config.segment_seconds),
            );
            recorder.evaluation = Some(Box::new(match evaluation {
                Ok(sink) => Self::start_sink(sink, config),
                Err(error) => Self {
                    evaluation: None,
                    queues: Arc::new((
                        Mutex::new(Queues {
                            failed: true,
                            error: Some(error.to_string()),
                            ..Default::default()
                        }),
                        Condvar::new(),
                    )),
                    config,
                    thread: None,
                },
            }));
        }
        Ok(recorder)
    }
    fn start_sink<S: RecordSink + Send + 'static>(
        sink: S,
        config: StrategyRecordingConfig,
    ) -> Self {
        let queues = Arc::new((Mutex::new(Queues::default()), Condvar::new()));
        let shared = queues.clone();
        let settings = config.clone();
        let thread = std::thread::spawn(move || {
            let result = write_records(BufWriter::new(sink), &shared, &settings);
            if let Err(error) = &result {
                let mut q = shared.0.lock().expect("record queue lock");
                q.failed = true;
                q.error = Some(error.to_string());
                tracing::error!(%error, "策略记录器后台写入失败");
            }
            result
        });
        Self {
            evaluation: None,
            queues,
            config,
            thread: Some(thread),
        }
    }
    pub fn record(&self, value: serde_json::Value) -> Result<()> {
        self.enqueue(value)
    }
    pub fn record_critical(&self, value: serde_json::Value) -> Result<()> {
        if value["kind"] == "run_metadata" {
            self.flush_signal_gates()?;
            self.queues
                .0
                .lock()
                .expect("record queue lock")
                .compact_signal_gates = value["signal_recording"] == "order_dispatch";
        }
        // 预算异常仍逐条保留决策身份，供本地执行耗时归因。
        if value["kind"] == "signal_gate"
            && value["reason"] != "local_processing_budget_exceeded"
            && self
                .queues
                .0
                .lock()
                .expect("record queue lock")
                .compact_signal_gates
        {
            let bucket = value["timestamp_ns"]
                .as_i64()
                .context("gate timestamp missing")?
                .div_euclid(1_000_000_000);
            let flush = {
                let q = self.queues.0.lock().expect("record queue lock");
                q.signal_gate_bucket != Some(bucket)
                    || q.signal_gates.len() >= self.config.critical_queue_capacity
            };
            if flush {
                self.flush_signal_gates()?;
            }
            let mut q = self.queues.0.lock().expect("record queue lock");
            if !q.closing && !q.failed {
                let key = serde_json::to_string(&(
                    &value["run_id"],
                    &value["market_id"],
                    &value["reason"],
                    &value["stage"],
                ))?;
                let count = value["intent_count"].as_u64().unwrap_or(1);
                q.signal_gate_bucket = Some(bucket);
                if let Some(previous) = q.signal_gates.get_mut(&key) {
                    previous["intent_count"] = previous["intent_count"]
                        .as_u64()
                        .unwrap()
                        .checked_add(count)
                        .context("gate count overflow")?
                        .into();
                    previous["last_timestamp_ns"] = value["timestamp_ns"].clone();
                } else {
                    let mut group = value;
                    group
                        .as_object_mut()
                        .context("gate object missing")?
                        .remove("decision_id");
                    group["intent_count"] = count.into();
                    group["first_timestamp_ns"] = group["timestamp_ns"].clone();
                    group["last_timestamp_ns"] = group["timestamp_ns"].clone();
                    group["count_scope"] = "one_second_gate_group".into();
                    q.signal_gates.insert(key, group);
                }
                return Ok(());
            }
        }
        if value["kind"] == "run_stopped" {
            self.flush_signal_gates()?;
        }
        if let Some(evaluation) = &self.evaluation
            && matches!(
                value["kind"].as_str(),
                Some(
                    "run_metadata"
                        | "run_stopped"
                        | "evaluation_market"
                        | "control_applied"
                        | "evaluation_quote_gap"
                )
            )
        {
            let mut copy = value.clone();
            copy.as_object_mut()
                .expect("record object")
                .remove("audit_sequence");
            copy["evaluation_stream"] = true.into();
            evaluation.enqueue(copy)?;
        }
        self.enqueue_critical(Record::Json(value))
    }
    fn flush_signal_gates(&self) -> Result<()> {
        let groups = std::mem::take(
            &mut self
                .queues
                .0
                .lock()
                .expect("record queue lock")
                .signal_gates,
        );
        for group in groups.into_values() {
            self.enqueue_critical(Record::Json(group))?;
        }
        Ok(())
    }
    pub(crate) fn record_metrics(&self, mut value: MetricsRecord, critical: bool) -> Result<()> {
        value.compact_periodic();
        self.flush_signal_gates()?;
        let value = Record::Metrics(Box::new(value));
        if critical {
            return self.enqueue_critical(value);
        }
        let mut queues = self.queues.0.lock().expect("record queue lock");
        if queues.closing || queues.failed {
            queues.dropped += 1;
            return Ok(());
        }
        self.enqueue_normal(&mut queues, value);
        Ok(())
    }
    pub(crate) fn record_market_final(&self, value: MarketFinalRecord) -> Result<()> {
        self.enqueue_critical(Record::MarketFinal(Box::new(value)))
    }
    pub(crate) fn record_decision(&self, mut value: DecisionRecord) -> Result<()> {
        if value
            .intents
            .iter()
            .any(|intent| !pm_strategies::registry::records_dispatch(&intent.reason))
        {
            let mut signal = value.clone();
            signal.kind = "order_signal";
            self.enqueue_critical(Record::Decision(Box::new(signal)))?;
        }
        // 采样以定价时刻截断，不能让旧slug再次入队；到期前已接受的样本仍可晚写盘。
        // 真实交易信号独立审计，不受fair采样边界影响。
        if value.context.market.timestamp_ns >= value.context.market.expiry_ns {
            return Ok(());
        }
        // 信号独立全量审计，普通状态不携带意图，避免评价重复计数。
        value.intents.clear();
        value.notification_bbo = None;
        value.audit_sequence = None;
        if let Some(evaluation) = &self.evaluation {
            return evaluation.record_decision(value);
        }
        let key = format!("decision:{}", value.context.market.market_id);
        let timestamp = value.context.market.timestamp_ns;
        let mut queues = self.queues.0.lock().expect("record queue lock");
        queues.decisions_seen += 1;
        if queues.closing || queues.failed {
            queues.decisions_dropped += 1;
            note_gap(&mut queues, timestamp);
            return Ok(());
        }
        self.enqueue_sampled(
            &mut queues,
            key,
            timestamp,
            Record::Decision(Box::new(value)),
        );
        Ok(())
    }
    /// 与决策共用评价流，独立采样。无盘口时不生成交易上下文或虚构买卖价。
    pub(crate) fn record_pricing_only(
        &self,
        run: &str,
        m: &pm_contracts::MarketSnapshot,
        p: &pm_contracts::PricingResult,
        reason: &'static str,
    ) -> Result<()> {
        if m.timestamp_ns >= m.expiry_ns {
            return Ok(());
        }
        self.evaluation.as_deref().unwrap_or(self).enqueue(serde_json::json!({
            "schema_version": 1, "kind": "pricing_only", "run_id": run,
            "book_reason": reason, "submission_enabled": false,
            "context": {
                "market": {
                    "market_id": m.market_id, "timestamp_ns": m.timestamp_ns, "expiry_ns": m.expiry_ns,
                    "spot": m.spot, "strike": m.strike, "spot_obi": m.spot_obi,
                    "spot_timestamp_ns": m.spot_timestamp_ns, "spot_age_ns": m.spot_age_ns
                },
                "pricing": {
                    "up_probability": p.up_probability, "base_up_probability": p.base_up_probability,
                    "raw_up_probability": p.raw_up_probability, "rv_mean": p.rv_mean,
                    "rv_timestamp_ns": p.rv_timestamp_ns
                }
            }
        }))
    }
    pub(crate) fn flush_market(&self, market: &str) {
        if let Some(evaluation) = &self.evaluation {
            evaluation.flush_market(market);
        }
        let mut queues = self.queues.0.lock().expect("record queue lock");
        for kind in ["decision", "pricing_only"] {
            if let Some((_, _, Some(record))) = queues.sampled.remove(&format!("{kind}:{market}")) {
                self.enqueue_normal(&mut queues, record);
            }
        }
    }
    pub(crate) fn record_evaluation_quote(&self, value: EvaluationQuoteRecord) -> Result<()> {
        let recorder = self.evaluation.as_deref().unwrap_or(self);
        let mut queues = recorder.queues.0.lock().expect("evaluation queue lock");
        if queues.closing || queues.failed {
            queues.dropped += 1;
            note_gap(&mut queues, value.timestamp_ns);
            return Ok(());
        }
        recorder.enqueue_normal(&mut queues, Record::EvaluationQuote(Box::new(value)));
        Ok(())
    }
    fn enqueue_critical(&self, value: Record) -> Result<()> {
        enqueue_critical(&self.queues, &self.config, value)
    }
    pub(crate) fn background_sender(
        &self,
    ) -> impl Fn(serde_json::Value) -> Result<()> + Send + 'static {
        let queues = self.queues.clone();
        let config = self.config.clone();
        move |value| {
            let mut q = queues.0.lock().expect("record queue lock");
            if q.closing || q.failed || q.telemetry.len() >= config.queue_capacity.min(256) {
                q.telemetry_dropped += 1;
                bail!("订单观测记录队列不可用");
            }
            q.telemetry.push_back(Record::Json(value));
            queues.1.notify_one();
            Ok(())
        }
    }
    fn enqueue(&self, value: serde_json::Value) -> Result<()> {
        let mut queues = self.queues.0.lock().expect("record queue lock");
        if queues.closing || queues.failed {
            queues.dropped += 1;
            return Ok(());
        }
        // 每种普通记录独立采样，不能覆盖同市场的决策状态。
        if self.config.sample_interval_ms > 0
            && let (Some(market), Some(timestamp)) = (
                value
                    .pointer("/context/market/market_id")
                    .and_then(|v| v.as_str()),
                value
                    .pointer("/context/market/timestamp_ns")
                    .and_then(|v| v.as_i64()),
            )
        {
            let key = format!(
                "{}:{market}",
                value["kind"].as_str().unwrap_or("diagnostic")
            );
            self.enqueue_sampled(&mut queues, key, timestamp, Record::Json(value));
            return Ok(());
        }
        self.enqueue_normal(&mut queues, Record::Json(value));
        Ok(())
    }
    fn enqueue_sampled(&self, queues: &mut Queues, key: String, timestamp: i64, value: Record) {
        if self.config.sample_interval_ms == 0 {
            self.enqueue_normal(queues, value);
            return;
        }
        let decision = matches!(&value, Record::Decision(d) if d.kind == "decision");
        let bucket = timestamp.div_euclid(self.config.sample_interval_ms as i64 * 1_000_000);
        if let Some((last_bucket, last_timestamp, pending)) = queues.sampled.get(&key) {
            // 定时试算按墙钟取时，随后到达的同桶行情可能更早。保留时间较新的结果。
            if bucket == *last_bucket
                && pending.is_some()
                && timestamp < *last_timestamp
                && key.starts_with("pricing_only:")
            {
                queues.coalesced += 1;
                return;
            }
            if timestamp < *last_timestamp || (bucket == *last_bucket && pending.is_none()) {
                queues.dropped += 1;
                queues.decisions_dropped += u64::from(decision);
                return;
            }
            if bucket == *last_bucket {
                queues.coalesced += 1;
                queues.decisions_coalesced += u64::from(decision);
                queues.sampled.insert(key, (bucket, timestamp, Some(value)));
                return;
            }
        }
        // 两种样本独立留存，但下一桶到来时都应及时落盘，无需等到再次缺盘或换场。
        let other = key
            .strip_prefix("decision:")
            .map(|m| format!("pricing_only:{m}"))
            .or_else(|| {
                key.strip_prefix("pricing_only:")
                    .map(|m| format!("decision:{m}"))
            });
        if let Some(other) = other
            && let Some((previous, _, pending)) = queues.sampled.get_mut(&other)
            && *previous < bucket
            && let Some(record) = pending.take()
        {
            self.enqueue_normal(queues, record);
        }
        if let Some((_, _, Some(previous))) =
            queues.sampled.insert(key, (bucket, timestamp, Some(value)))
        {
            self.enqueue_normal(queues, previous);
        }
    }
    fn enqueue_normal(&self, queues: &mut Queues, value: Record) {
        if queues.normal.len() >= self.config.queue_capacity {
            match &value {
                Record::Decision(d) => note_gap(queues, d.context.market.timestamp_ns),
                Record::EvaluationQuote(q) => note_gap(queues, q.timestamp_ns),
                _ => {}
            }
            queues.dropped += 1;
            queues.decisions_dropped +=
                u64::from(matches!(&value, Record::Decision(d) if d.kind == "decision"));
        } else {
            queues.normal.push_back(value);
            queues.normal_high_water = queues.normal_high_water.max(queues.normal.len());
            self.queues.1.notify_one();
        }
    }
    pub fn dropped(&self) -> u64 {
        self.queues.0.lock().expect("record queue lock").dropped
    }
    pub fn audit_healthy(&self) -> bool {
        let q = self.queues.0.lock().expect("record queue lock");
        !q.failed && !q.closing && q.critical_failures == 0
    }
    pub fn health(&self) -> RecorderHealth {
        let q = self.queues.0.lock().expect("record queue lock");
        RecorderHealth {
            gap_start_ns: q.gap_start_ns,
            gap_end_ns: q.gap_end_ns,
            evaluation: self.evaluation.as_ref().map(|e| Box::new(e.health())),
            telemetry_depth: q.telemetry.len(),
            telemetry_dropped: q.telemetry_dropped,
            decisions_seen: q.decisions_seen,
            decisions_coalesced: q.decisions_coalesced,
            decisions_dropped: q.decisions_dropped,
            decisions_pending: (q.decisions_seen
                - q.decisions_coalesced
                - q.decisions_dropped
                - q.decisions_written) as usize,
            decisions_written: q.decisions_written,
            signals_accepted: q.signals_accepted,
            signal_gate_groups_pending: q.signal_gates.len(),
            normal_depth: q.normal.len(),
            critical_depth: q.critical.len(),
            sampled_depth: q.sampled.values().filter(|(_, _, r)| r.is_some()).count(),
            normal_high_water: q.normal_high_water,
            critical_high_water: q.critical_high_water,
            diagnostic_dropped: q.dropped,
            sampled_coalesced: q.coalesced,
            critical_failures: q.critical_failures,
            critical_accepted_sequence: q.critical_accepted,
            critical_written_sequence: q.critical_written,
            critical_persisted_sequence: q.critical_persisted,
            written: q.written,
            persisted: q.persisted,
            closing: q.closing,
            writer_failed: q.failed,
            error: q.error.clone(),
            metrics: q.metrics.cumulative(),
        }
    }
    pub fn close(&mut self) -> Result<()> {
        self.flush_signal_gates()?;
        if let Some(evaluation) = &mut self.evaluation
            && let Err(error) = evaluation.close()
        {
            tracing::error!(%error, "评价记录失败，关键交易审计独立运行");
        }
        self.queues.0.lock().expect("record queue lock").closing = true;
        self.queues.1.notify_one();
        if let Some(thread) = self.thread.take() {
            match thread.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(error),
                Err(_) => bail!("策略记录线程异常退出"),
            }
        }
        if let Some(error) = &self.queues.0.lock().expect("record queue lock").error {
            bail!("{error}");
        }
        Ok(())
    }
}
fn note_gap(queues: &mut Queues, timestamp: i64) {
    queues.gap_start_ns = Some(queues.gap_start_ns.map_or(timestamp, |v| v.min(timestamp)));
    queues.gap_end_ns = Some(queues.gap_end_ns.map_or(timestamp, |v| v.max(timestamp)));
}
impl Drop for Recorder {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

trait RecordSink: Write {
    fn sync_records(&self) -> std::io::Result<()>;
    fn rotation_due(&self, _buffered: usize) -> bool {
        false
    }
    fn rotate(&mut self) -> Result<()> {
        Ok(())
    }
    fn finish_records(&mut self) -> Result<()> {
        Ok(())
    }
}
impl RecordSink for pm_archive::stream::SegmentedWriter {
    fn sync_records(&self) -> std::io::Result<()> {
        self.sync_all()
    }
    fn rotation_due(&self, buffered: usize) -> bool {
        self.rotation_due(buffered)
    }
    fn rotate(&mut self) -> Result<()> {
        self.rotate()
    }
    fn finish_records(&mut self) -> Result<()> {
        self.finish()
    }
}
impl RecordSink for std::fs::File {
    fn sync_records(&self) -> std::io::Result<()> {
        self.sync_all()
    }
}
fn sync_records<S: RecordSink>(
    writer: &mut BufWriter<S>,
    shared: &Arc<(Mutex<Queues>, Condvar)>,
) -> Result<()> {
    let started = Instant::now();
    writer.flush()?;
    let flushed = pm_nautilus::metrics::elapsed_ns(started);
    let started = Instant::now();
    writer.get_ref().sync_records()?;
    let mut q = shared.0.lock().expect("record queue lock");
    q.metrics.observe("record_flush", flushed);
    q.metrics
        .observe("record_fsync", pm_nautilus::metrics::elapsed_ns(started));
    q.persisted = q.written;
    q.critical_persisted = q.critical_written;
    Ok(())
}
fn write_records<S: RecordSink>(
    mut writer: BufWriter<S>,
    shared: &Arc<(Mutex<Queues>, Condvar)>,
    config: &StrategyRecordingConfig,
) -> Result<()> {
    let interval = Duration::from_secs_f64(config.flush_interval_seconds);
    let mut last_sync = Instant::now();
    let mut records_since_sync = 0;
    loop {
        let mut batch = Vec::with_capacity(config.batch_size);
        let closing;
        {
            let mut queues = shared.0.lock().expect("record queue lock");
            if queues.normal.is_empty()
                && queues.critical.is_empty()
                && queues.telemetry.is_empty()
                && !queues.closing
            {
                queues = shared
                    .1
                    .wait_timeout(queues, interval.min(Duration::from_millis(100)))
                    .expect("record queue wait")
                    .0;
            }
            closing = queues.closing;
            if closing {
                let sampled = std::mem::take(&mut queues.sampled);
                queues
                    .normal
                    .extend(sampled.into_values().filter_map(|(_, _, value)| value));
            }
            while batch.len() < config.batch_size {
                let next = queues
                    .critical
                    .pop_front()
                    .or_else(|| queues.telemetry.pop_front())
                    .or_else(|| queues.normal.pop_front());
                if let Some(value) = next {
                    batch.push(value);
                } else {
                    break;
                }
            }
        }
        let empty = batch.is_empty();
        for value in batch {
            let started = Instant::now();
            write_record(&mut writer, &value)?;
            writer.write_all(b"\n")?;
            {
                let mut q = shared.0.lock().expect("record queue lock");
                q.written += 1;
                q.decisions_written +=
                    u64::from(matches!(&value, Record::Decision(d) if d.kind == "decision"));
                if let Some(sequence) = value.audit_sequence() {
                    q.critical_written = sequence;
                }
                q.metrics
                    .observe("record_write", pm_nautilus::metrics::elapsed_ns(started));
            }
            records_since_sync += 1;
            if writer.get_ref().rotation_due(writer.buffer().len()) {
                sync_records(&mut writer, shared)?;
                writer.get_mut().rotate()?;
                records_since_sync = 0;
                last_sync = Instant::now();
            }
            if records_since_sync >= config.fsync_every_records {
                sync_records(&mut writer, shared)?;
                records_since_sync = 0;
                last_sync = Instant::now();
            }
        }
        if last_sync.elapsed() >= interval {
            sync_records(&mut writer, shared)?;
            records_since_sync = 0;
            last_sync = Instant::now();
        }
        if closing && empty {
            break;
        }
    }
    sync_records(&mut writer, shared)?;
    writer.get_mut().finish_records()?;
    Ok(())
}

fn enqueue_critical(
    shared: &Arc<(Mutex<Queues>, Condvar)>,
    config: &StrategyRecordingConfig,
    mut value: Record,
) -> Result<()> {
    let mut queues = shared.0.lock().expect("record queue lock");
    if queues.closing || queues.failed {
        queues.critical_failures += 1;
        let error = queues
            .error
            .get_or_insert_with(|| "critical recorder is closed".into());
        bail!("{error}");
    }
    if queues.critical.len() >= config.critical_queue_capacity {
        queues.critical_failures += 1;
        queues
            .error
            .get_or_insert_with(|| "critical record queue is full".into());
        bail!(
            "critical record queue is full (capacity={})",
            config.critical_queue_capacity
        );
    }
    let sequence = queues.critical_accepted + 1;
    match &mut value {
        Record::Json(value) => {
            let Some(object) = value.as_object_mut() else {
                queues.critical_failures += 1;
                queues.error = Some("critical record must be a JSON object".into());
                bail!("critical record must be a JSON object");
            };
            object.insert("audit_sequence".into(), sequence.into());
        }
        Record::Decision(value) => {
            value.audit_sequence = Some(sequence);
            if value.kind == "order_signal" {
                queues.signals_accepted += value.intents.len() as u64;
            }
        }
        Record::EvaluationQuote(value) => value.audit_sequence = sequence,
        Record::Metrics(value) => value.audit_sequence = Some(sequence),
        Record::MarketFinal(value) => value.audit_sequence = Some(sequence),
    }
    queues.critical_accepted = sequence;
    queues.critical.push_back(value);
    queues.critical_high_water = queues.critical_high_water.max(queues.critical.len());
    shared.1.notify_one();
    Ok(())
}
