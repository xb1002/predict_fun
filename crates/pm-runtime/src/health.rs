use pm_contracts::CanonicalEvent;
use pm_market_data::{LiveConfig, input_health::StreamBinding};
use pm_nautilus::metrics::{Metrics, MetricsSnapshot, timestamp_age};
use serde::Serialize;

#[derive(Default, Serialize)]
pub struct StreamHealth {
    pub received: u64,
    pub last_received_ns: i64,
    pub last_event_ns: i64,
    pub backfill_rows: u64,
    pub missing_seconds_detected: u64,
}
struct Stream {
    binding: StreamBinding,
    health: StreamHealth,
    metrics: Metrics,
}
#[derive(Default)]
pub struct InputHealth {
    streams: Vec<Stream>,
}
impl InputHealth {
    pub fn from_config(config: &LiveConfig) -> Self {
        Self {
            streams: config
                .input_health_bindings()
                .into_iter()
                .map(|binding| Stream {
                    binding,
                    health: StreamHealth::default(),
                    metrics: Metrics::default(),
                })
                .collect(),
        }
    }
    pub fn observe(&mut self, event: &CanonicalEvent, metrics: &mut Metrics) {
        let Some(state) = self.streams.iter_mut().find(|s| s.binding.matches(event)) else {
            metrics.increment("input_health_unregistered_event");
            return;
        };
        let binding = &state.binding;
        let stream = &mut state.health;
        let envelope = event.envelope();
        stream.received += 1;
        if let Some(interval) = binding.gap_interval_ns {
            if stream.last_event_ns > 0
                && envelope.ts_event_ns > stream.last_event_ns.saturating_add(interval)
            {
                stream.missing_seconds_detected +=
                    ((envelope.ts_event_ns - stream.last_event_ns) / interval - 1) as u64;
            }
            stream.backfill_rows +=
                u64::from(binding.backfill_source == Some(envelope.source.as_str()));
        }
        stream.last_event_ns = stream.last_event_ns.max(envelope.ts_event_ns);
        stream.last_received_ns = stream.last_received_ns.max(envelope.ts_init_ns);
        let Some(source_time) = binding.source_time else {
            return;
        };
        if !binding.samples_latency(event) {
            return;
        }
        if envelope.ts_event_ns <= 0
            || envelope.ts_init_ns <= 0
            || envelope.server_time_source != source_time
        {
            if metrics.enabled {
                state.metrics.increment("latency_missing_timestamp");
            }
        } else if let Some(delay) = timestamp_age(envelope.ts_init_ns, envelope.ts_event_ns) {
            if metrics.enabled {
                state.metrics.observe("receive_latency", delay);
            }
        } else if metrics.enabled {
            state.metrics.increment("latency_negative_timestamp");
        }
    }
    pub fn snapshot(&self, now: i64) -> serde_json::Value {
        serde_json::Value::Object(self.streams.iter().map(|s| {
            let stream = &s.health;
            (s.binding.descriptor.id.clone(),serde_json::json!({
                "descriptor":s.binding.descriptor,"received":stream.received,"last_received_ns":stream.last_received_ns,
                "last_event_ns":stream.last_event_ns,"receive_age_ns":timestamp_age(now,stream.last_received_ns),
                "event_age_ns":timestamp_age(now,stream.last_event_ns),"backfill_rows":stream.backfill_rows,
                "missing_seconds_detected":stream.missing_seconds_detected,
            }))
        }).collect())
    }
    pub fn window(&self) -> std::collections::BTreeMap<String, MetricsSnapshot> {
        self.streams
            .iter()
            .filter(|s| s.binding.source_time.is_some())
            .map(|s| (s.binding.descriptor.id.clone(), s.metrics.window()))
            .collect()
    }
    pub fn reset_window(&mut self) {
        for s in &mut self.streams {
            s.metrics.reset_window();
        }
    }
}
