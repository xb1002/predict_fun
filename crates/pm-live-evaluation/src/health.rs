use crate::{Result, ingest::Store};
use anyhow::{Context, ensure};
use pm_evaluation::samples::Query;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Distribution {
    pub count: u64,
    pub zero_count: u64,
    pub total_ns: u128,
    pub maximum_ns: u64,
    pub buckets: BTreeMap<usize, u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct LatencyReport {
    pub count: u64,
    pub mean_ns: Option<f64>,
    pub p50_ns: Option<u64>,
    pub p90_ns: Option<u64>,
    pub p95_ns: Option<u64>,
    pub p99_ns: Option<u64>,
    pub max_ns: Option<u64>,
    pub distribution: Distribution,
}
impl Distribution {
    pub fn merge_summary(&mut self, s: &Value) -> Result<()> {
        let d = &s["distribution"];
        ensure!(
            d["schema_version"] == 1 && d["sub_buckets"] == 32,
            "不兼容延迟分布"
        );
        let count = s["count"].as_u64().context("histogram count missing")?;
        let zeros = d["zero_count"].as_u64().context("zero count missing")?;
        let pairs: Vec<(usize, u64)> = serde_json::from_value(d["buckets"].clone())?;
        let mut seen = BTreeSet::new();
        ensure!(
            pairs.iter().all(|(i, _)| *i < 2048 && seen.insert(*i)),
            "直方图桶无效或重复"
        );
        ensure!(
            zeros.checked_add(
                pairs
                    .iter()
                    .try_fold(0u64, |sum, (_, n)| sum.checked_add(*n))
                    .context("count overflow")?
            ) == Some(count),
            "分布数量不匹配"
        );
        self.count = self.count.checked_add(count).context("count overflow")?;
        self.zero_count = self
            .zero_count
            .checked_add(zeros)
            .context("count overflow")?;
        self.total_ns = self
            .total_ns
            .checked_add(
                d["total_ns"]
                    .as_str()
                    .context("histogram total missing")?
                    .parse::<u128>()?,
            )
            .context("total overflow")?;
        self.maximum_ns = self
            .maximum_ns
            .max(s["max_ns"].as_u64().context("max missing")?);
        for (i, n) in pairs {
            *self.buckets.entry(i).or_default() += n;
        }
        Ok(())
    }
    fn quantile(&self, p: u64) -> Option<u64> {
        if self.count == 0 {
            return None;
        }
        let target = (u128::from(self.count) * u128::from(p)).div_ceil(100);
        let mut n = u128::from(self.zero_count);
        if n >= target {
            return Some(0);
        }
        for (index, count) in &self.buckets {
            n += u128::from(*count);
            if n >= target {
                let exponent = index / 32;
                let upper = (1u128 << exponent)
                    + (((index % 32 + 1) as u128) << exponent.saturating_sub(5))
                    - 1;
                return Some(upper.min(u128::from(self.maximum_ns)) as u64);
            }
        }
        Some(self.maximum_ns)
    }
    pub fn report(self) -> LatencyReport {
        LatencyReport {
            count: self.count,
            mean_ns: (self.count > 0).then(|| self.total_ns as f64 / self.count as f64),
            p50_ns: self.quantile(50),
            p90_ns: self.quantile(90),
            p95_ns: self.quantile(95),
            p99_ns: self.quantile(99),
            max_ns: (self.count > 0).then_some(self.maximum_ns),
            distribution: self,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct HealthReport {
    pub as_of_ns: i64,
    pub generation: u64,
    pub processed_records: u64,
    pub last_processed_timestamp_ns: Option<i64>,
    pub timestamp_lag_ns: Option<i64>,
    pub unread_bytes: BTreeMap<String, u64>,
    pub interval_count: usize,
    pub boundary_intervals_excluded: usize,
    pub incompatible_or_legacy_distributions: usize,
    pub distributions: BTreeMap<String, LatencyReport>,
    pub counters: BTreeMap<String, u64>,
    pub latest_runtime_health: BTreeMap<String, Value>,
    pub settlement_poll: BTreeMap<String, Value>,
    pub unavailable: Vec<String>,
}
pub fn evaluate(store: &Store, query: &Query, as_of_ns: i64) -> Result<HealthReport> {
    let rows = if store.state.markets.is_empty() {
        vec![]
    } else {
        store.runtime_records()?
    };
    let mut report = evaluate_rows(rows, query, as_of_ns)?;
    report.generation = store.state.generation;
    report.processed_records = store.state.records;
    report.last_processed_timestamp_ns = store.state.last_timestamp_ns;
    report.timestamp_lag_ns = store
        .state
        .last_timestamp_ns
        .and_then(|t| as_of_ns.checked_sub(t));
    report.settlement_poll = store.state.settlement_poll.clone();
    for (source, cursor) in &store.state.sources {
        if pm_archive::input::exists(std::path::Path::new(source)) {
            let len = pm_archive::input::logical_len(std::path::Path::new(source))?;
            ensure!(len >= cursor.offset, "输入尾部截断");
            report
                .unread_bytes
                .insert(source.clone(), len - cursor.offset);
        } else {
            report
                .unavailable
                .push(format!("source_not_present:{source}"));
        }
    }
    Ok(report)
}

/// 复用已录制窗口的完整直方图；调用方负责增量读取与保留窗口。
pub fn evaluate_rows(
    rows: impl IntoIterator<Item = Value>,
    query: &Query,
    as_of_ns: i64,
) -> Result<HealthReport> {
    let mut histograms: BTreeMap<String, Distribution> = BTreeMap::new();
    let mut counters = BTreeMap::new();
    let mut latest = BTreeMap::new();
    let mut latest_ts = BTreeMap::new();
    let mut intervals = BTreeSet::new();
    let mut excluded = 0;
    let mut legacy = 0;
    for mut row in rows {
        let final_market = (row["kind"] == "market_final")
            .then(|| row["market_id"].as_str().unwrap_or("unknown").to_owned());
        if final_market.is_some() && !row["interval"].is_null() {
            let interval = &row["interval"];
            row["interval"] = serde_json::json!({"start_ns":interval["start_ns"],"end_ns":interval["end_ns"],
                "runtime":{},"bridge":{},"markets":[{"market_id":row["market_id"],"metrics":interval["metrics"]}]});
        }
        let run = row["run_id"].as_str().unwrap_or("unknown");
        if query.run_id.as_ref().is_some_and(|r| r != run) {
            continue;
        }
        let Some(ts) = row["timestamp_ns"].as_i64() else {
            continue;
        };
        if final_market.is_none()
            && row["kind"]
                .as_str()
                .is_none_or(|k| !k.starts_with("metrics_"))
        {
            continue;
        }
        if final_market.is_none()
            && query.window.is_none_or(|w| w.contains(ts))
            && latest_ts.get(run).is_none_or(|old| ts > *old)
        {
            latest_ts.insert(run.to_owned(), ts);
            let mut inputs = row["input_health"].clone();
            pm_contracts::input_health::describe_legacy_inputs(&mut inputs);
            latest.insert(run.to_owned(),serde_json::json!({"timestamp_ns":ts,"input_health":inputs,
                "bridge_health":row["bridge_health"],"transport":row["transport"],"model":row["model"],"recorder":row["recorder"]}));
        }
        let interval = &row["interval"];
        if interval.is_null() {
            legacy += 1;
            continue;
        }
        let start = interval["start_ns"]
            .as_i64()
            .context("interval start missing")?;
        let end = interval["end_ns"]
            .as_i64()
            .context("interval end missing")?;
        if query
            .window
            .is_some_and(|w| start < w.start_ns || end > w.end_ns)
        {
            excluded += 1;
            continue;
        }
        if !intervals.insert((run.to_owned(), start, end, final_market)) {
            continue;
        }
        let mut components = vec![
            ("runtime".to_owned(), &interval["runtime"]),
            ("bridge".to_owned(), &interval["bridge"]),
        ];
        if let Some(inputs) = interval["inputs"].as_object() {
            for (id, metrics) in inputs {
                components.push((format!("input:{id}"), metrics));
            }
        }
        if let Some(markets) = interval["markets"].as_array() {
            for m in markets {
                components.push((
                    format!(
                        "market:{}",
                        m["market_id"].as_str().context("market id missing")?
                    ),
                    &m["metrics"],
                ));
            }
        }
        for (component, metrics) in components {
            if let Some(cs) = metrics["counters"].as_object() {
                for (name, value) in cs {
                    *counters
                        .entry(format!("{run}/{component}/{name}"))
                        .or_default() += value.as_u64().context("counter invalid")?;
                }
            }
            if let Some(ds) = metrics["durations"].as_object() {
                for (name, value) in ds {
                    if value["distribution"].is_null() {
                        legacy += 1;
                        continue;
                    }
                    histograms
                        .entry(format!("{run}/{component}/{name}"))
                        .or_default()
                        .merge_summary(value)?;
                }
            }
        }
    }
    let mut unavailable = vec![];
    if intervals.is_empty() {
        unavailable.push("mergeable_interval_histograms_not_recorded".into());
    }
    if query.model_version.is_some()
        || query.parameter_version.is_some()
        || query.sampling.is_some()
        || query.outcome.is_some()
    {
        unavailable.push("runtime_health_is_run_level_not_probability_stratum".into());
    }
    Ok(HealthReport {
        as_of_ns,
        generation: 0,
        processed_records: 0,
        last_processed_timestamp_ns: None,
        timestamp_lag_ns: None,
        unread_bytes: BTreeMap::new(),
        interval_count: intervals.len(),
        boundary_intervals_excluded: excluded,
        incompatible_or_legacy_distributions: legacy,
        distributions: histograms
            .into_iter()
            .map(|(k, h)| (k, h.report()))
            .collect(),
        counters,
        latest_runtime_health: latest,
        settlement_poll: BTreeMap::new(),
        unavailable,
    })
}
