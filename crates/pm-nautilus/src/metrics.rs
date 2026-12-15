//! 固定精度、固定内存的耗时统计；外部时间戳不能用于本地耗时计时。
use serde::Serialize;
use std::{collections::BTreeMap, time::Instant};

const SUB_BUCKETS: usize = 32;
const BUCKETS: usize = 64 * SUB_BUCKETS;

pub struct LatencyHistogram {
    buckets: Box<[u64; BUCKETS]>,
    count: u64,
    total: u128,
    maximum: u64,
    zero_count: u64,
}
impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: Box::new([0; BUCKETS]),
            count: 0,
            total: 0,
            maximum: 0,
            zero_count: 0,
        }
    }
}
#[derive(Clone, Debug, Serialize)]
pub struct LatencySummary {
    pub count: u64,
    pub mean_ns: f64,
    pub p50_ns: u64,
    pub p90_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub max_ns: u64,
    pub distribution: LatencyDistribution,
}
#[derive(Clone, Debug, Serialize)]
pub struct LatencyDistribution {
    pub schema_version: u32,
    pub sub_buckets: usize,
    pub zero_count: u64,
    pub total_ns: String,
    pub buckets: Vec<(usize, u64)>,
}
impl LatencyHistogram {
    pub fn observe(&mut self, value: u64) {
        self.count += 1;
        self.total += u128::from(value);
        self.maximum = self.maximum.max(value);
        if value == 0 {
            self.zero_count += 1;
            return;
        }
        let exponent = 63 - value.max(1).leading_zeros() as usize;
        let shift = exponent.saturating_sub(5);
        let sub = ((value.saturating_sub(1u64 << exponent)) >> shift) as usize;
        self.buckets[exponent * SUB_BUCKETS + sub] += 1;
    }
    fn percentile(&self, numerator: u64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let target = (u128::from(self.count) * u128::from(numerator)).div_ceil(100);
        let mut cumulative = u128::from(self.zero_count);
        if cumulative >= target {
            return 0;
        }
        for (index, count) in self.buckets.iter().enumerate() {
            cumulative += u128::from(*count);
            if cumulative >= target {
                let exponent = index / SUB_BUCKETS;
                let shift = exponent.saturating_sub(5);
                let upper =
                    (1u128 << exponent) + (((index % SUB_BUCKETS + 1) as u128) << shift) - 1;
                return upper.min(u128::from(self.maximum)) as u64;
            }
        }
        self.maximum
    }
    pub fn summary(&self) -> LatencySummary {
        LatencySummary {
            count: self.count,
            mean_ns: if self.count == 0 {
                0.0
            } else {
                self.total as f64 / self.count as f64
            },
            p50_ns: self.percentile(50),
            p90_ns: self.percentile(90),
            p95_ns: self.percentile(95),
            p99_ns: self.percentile(99),
            max_ns: self.maximum,
            distribution: LatencyDistribution {
                schema_version: 1,
                sub_buckets: SUB_BUCKETS,
                zero_count: self.zero_count,
                total_ns: self.total.to_string(),
                buckets: self
                    .buckets
                    .iter()
                    .enumerate()
                    .filter(|(_, n)| **n > 0)
                    .map(|(i, n)| (i, *n))
                    .collect(),
            },
        }
    }
}

#[derive(Default)]
struct Period {
    counters: BTreeMap<&'static str, u64>,
    durations: BTreeMap<&'static str, LatencyHistogram>,
}
#[derive(Serialize)]
pub struct MetricsSnapshot {
    pub counters: BTreeMap<&'static str, u64>,
    pub durations: BTreeMap<&'static str, LatencySummary>,
}
impl Period {
    fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            counters: self.counters.clone(),
            durations: self
                .durations
                .iter()
                .map(|(name, histogram)| (*name, histogram.summary()))
                .collect(),
        }
    }
    fn clear(&mut self) {
        for value in self.counters.values_mut() {
            *value = 0;
        }
        for histogram in self.durations.values_mut() {
            histogram.buckets.fill(0);
            histogram.count = 0;
            histogram.total = 0;
            histogram.maximum = 0;
            histogram.zero_count = 0;
        }
    }
}

pub struct Metrics {
    pub enabled: bool,
    window: Period,
    cumulative: Period,
}
impl Default for Metrics {
    fn default() -> Self {
        Self::new(true)
    }
}
impl Metrics {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            window: Period::default(),
            cumulative: Period::default(),
        }
    }
    pub fn start(&self) -> Option<Instant> {
        self.enabled.then(Instant::now)
    }
    pub fn increment(&mut self, name: &'static str) {
        self.add(name, 1);
    }
    // 名称由代码中的固定集合提供，禁止以市场或订单 ID 作为聚合键。
    pub fn add(&mut self, name: &'static str, count: u64) {
        if !self.enabled {
            return;
        }
        *self.window.counters.entry(name).or_default() += count;
        *self.cumulative.counters.entry(name).or_default() += count;
    }
    pub fn observe(&mut self, name: &'static str, value: u64) {
        if !self.enabled {
            return;
        }
        if value > 3_000_000 {
            match name {
                "input_to_decision" => self.increment("input_to_decision_over_3ms"),
                "trigger_to_decision" => self.increment("trigger_to_decision_over_3ms"),
                "input_to_order_ready" => self.increment("input_to_order_ready_over_3ms"),
                _ => {}
            }
        }
        self.window
            .durations
            .entry(name)
            .or_default()
            .observe(value);
        self.cumulative
            .durations
            .entry(name)
            .or_default()
            .observe(value);
    }
    pub fn finish(&mut self, name: &'static str, start: Option<Instant>) -> Option<u64> {
        start.map(|start| {
            let ns = elapsed_ns(start);
            self.observe(name, ns);
            ns
        })
    }
    pub fn window(&self) -> MetricsSnapshot {
        self.window.snapshot()
    }
    pub fn reset_window(&mut self) {
        self.window.clear();
    }
    pub fn cumulative(&self) -> MetricsSnapshot {
        self.cumulative.snapshot()
    }
}
pub fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}
pub fn timestamp_age(now: i64, timestamp: i64) -> Option<u64> {
    u64::try_from(i128::from(now) - i128::from(timestamp)).ok()
}
