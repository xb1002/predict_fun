//! 订单观测后台消费：热路径不解析/序列化原始消息，不排序或同步落盘。
use crate::recording::Recorder;
use crate::telemetry::{self, Observation};
use anyhow::Result;
use serde_json::{Value, json};
use std::{
    thread::JoinHandle,
    time::{Duration, Instant},
};

pub(crate) struct TransportRecording {
    subscription: Option<telemetry::Subscription>,
    thread: Option<JoinHandle<()>>,
}
impl TransportRecording {
    pub fn start(recorder: &Recorder, run: String, capacity: usize) -> Result<Self> {
        // 最高 256 个观测，WS 单帧最多 64KiB：原文队列上界约16MiB。
        let (subscription, rx) =
            telemetry::subscribe(capacity.min(256)).map_err(anyhow::Error::msg)?;
        let record = recorder.background_sender();
        let baseline = telemetry::lost();
        let thread = std::thread::Builder::new().name("order-observations".into()).spawn(move || {
            let failed = std::cell::Cell::new(0u64);
            let mut parse_failed = 0u64;
            let mut last_health = Instant::now();
            let record_row = |value: Value| {
                if record(value).is_err() { failed.set(failed.get()+1); }
            };
            loop {
                match rx.recv_timeout(Duration::from_secs(1)) {
                    Ok(observation) => {
                        let parsed = match facts(observation) {
                            Ok(facts) => facts,
                            Err(()) => { parse_failed += 1; Vec::new() },
                        };
                        for fact in parsed {
                            let ts = fact["stamp"]["wall_ns"].clone();
                            record_row(json!({"schema_version":2,"kind":"order_transport","run_id":run,
                                "timestamp_ns":ts,"transport":fact}));
                        }
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {},
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                }
                if last_health.elapsed() >= Duration::from_secs(60) {
                    let _ = record(json!({"kind":"order_transport_health","run_id":run,
                        "timestamp_ns":telemetry::Stamp::now().wall_ns,"queue_lost":telemetry::lost()-baseline,"record_failed":failed.get(),"parse_failed":parse_failed}));
                    last_health = Instant::now();
                }
            }
            let failed=failed.get();
            let lost = telemetry::lost()-baseline;
            let _ = record(json!({"kind":"order_transport_health","run_id":run,
                "timestamp_ns":telemetry::Stamp::now().wall_ns,"queue_lost":lost,"record_failed":failed,"parse_failed":parse_failed}));
            if lost > 0 || failed > 0 || parse_failed > 0 { tracing::warn!(lost, failed, parse_failed, "订单观测存在缺失，执行链路未等待记录"); }
        })?;
        Ok(Self {
            subscription: Some(subscription),
            thread: Some(thread),
        })
    }
    pub fn close(&mut self) -> Result<()> {
        self.subscription.take();
        if let Some(thread) = self.thread.take() {
            thread
                .join()
                .map_err(|_| anyhow::anyhow!("订单观测后台线程异常"))?;
        }
        Ok(())
    }
}
impl Drop for TransportRecording {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

pub(crate) fn facts(observation: Observation) -> Result<Vec<Value>, ()> {
    match observation {
        Observation::Fact(fact) => Ok(vec![serde_json::to_value(fact).expect("订单观测序列化")]),
        Observation::Diagnostic(value) => {
            Ok(vec![serde_json::to_value(value).expect("研究分段序列化")])
        }
    }
}
