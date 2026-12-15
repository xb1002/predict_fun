use crate::{
    Result,
    ingest::{Store, decode_market_versions, decode_pricing_market},
};
use pm_evaluation::{
    reports::{self, EvaluationConfig, Report},
    storage,
};
use serde::{Deserialize, Serialize};
use std::{fs, path::Path};

const LIVE_INPUT_VERSION: &str = "live-input-v6-local-visible-quotes";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Snapshot {
    pub schema_version: u32,
    pub as_of_ns: i64,
    pub result_version: String,
    pub model_evaluation: Report,
    pub execution: Vec<crate::execution::ExecutionReport>,
    pub trading_by_run: std::collections::BTreeMap<String, pm_evaluation::trading::TradingReport>,
    pub health: crate::health::HealthReport,
    pub runs: std::collections::BTreeMap<String, serde_json::Value>,
    pub control_owner: String,
}
pub fn snapshot(store: &Store, config: &EvaluationConfig, as_of_ns: i64) -> Result<Snapshot> {
    let model_evaluation = publish(store, config)?;
    let execution = store
        .state
        .markets
        .values()
        .filter(|e| config.query.matches_market(&e.market))
        .filter(|e| {
            config
                .query
                .window
                .is_none_or(|w| e.market.start_ns < w.end_ns)
        })
        .map(|e| crate::execution::evaluate(store, e, &config.query))
        .collect::<Result<Vec<_>>>()?;
    let health = crate::health::evaluate(store, &config.query, as_of_ns)?;
    let mut by_run =
        std::collections::BTreeMap::<String, Vec<pm_evaluation::trading::TradeMarketReport>>::new();
    for e in &execution {
        by_run
            .entry(e.identity.run_id.clone())
            .or_default()
            .extend(e.trading.markets.clone());
    }
    let trading_by_run = by_run
        .into_iter()
        .map(|(run, markets)| (run, pm_evaluation::trading::aggregate(markets, "USDT")))
        .collect();
    Ok(Snapshot {
        schema_version: 1,
        as_of_ns,
        result_version: storage::fingerprint(&(
            LIVE_INPUT_VERSION,
            store.state.generation,
            &model_evaluation.evaluation_version,
            config,
        ))?,
        model_evaluation,
        execution,
        trading_by_run,
        health,
        runs: store.state.runs.clone(),
        control_owner: "pm-runtime; commands not implemented".into(),
    })
}
pub fn publish_snapshot(
    store: &Store,
    config: &EvaluationConfig,
    as_of_ns: i64,
) -> Result<Snapshot> {
    let result = snapshot(store, config, as_of_ns)?;
    let root = store.root.join("snapshots");
    fs::create_dir_all(&root)?;
    let path = root.join(format!(
        "{:020}-{}-{}.json",
        as_of_ns,
        store.state.generation,
        storage::fingerprint(&(LIVE_INPUT_VERSION, config))?
    ));
    if !path.exists() {
        storage::create_json(&path, &result)?;
    }
    Ok(result)
}
pub fn latest_snapshot(root: &Path) -> Result<Snapshot> {
    let mut paths = fs::read_dir(root.join("snapshots"))?
        .map(|e| e.map(|e| e.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    paths.retain(|p| p.extension().is_some_and(|e| e == "json"));
    paths.sort();
    storage::read_json(
        paths
            .last()
            .ok_or_else(|| anyhow::anyhow!("没有已发布快照"))?,
    )
}

pub fn publish(store: &Store, config: &EvaluationConfig) -> Result<Report> {
    config.validate()?;
    fs::create_dir_all(store.root.join("cache"))?;
    let mut contributions = vec![];
    for entry in store.state.markets.values() {
        if config.query.window.is_some_and(|w| {
            entry.market.expiry_ns <= w.start_ns || entry.market.start_ns >= w.end_ns
        }) {
            continue;
        }
        let cache = store.root.join("cache").join(format!(
            "{}-{}-{}.json",
            storage::fingerprint(&entry.market.identity)?,
            entry.revision,
            storage::fingerprint(&("evaluation-v5-control-versions", LIVE_INPUT_VERSION, {
                let mut c = config.clone();
                if c.query.window.is_some_and(|w| {
                    w.start_ns <= entry.market.start_ns && w.end_ns >= entry.market.expiry_ns
                }) {
                    c.query.window = None;
                }
                c
            }))?
        ));
        if cache.exists() {
            contributions.extend(storage::read_json::<Vec<reports::Contribution>>(&cache)?);
        } else {
            let mut data = if config.uses_recorded_strategy() {
                decode_market_versions(store, entry)?
            } else {
                vec![decode_pricing_market(store, entry)?]
            };
            for market in &mut data {
                pm_evaluation::sampling::resample(market, config.historical_sample_interval_ms)?;
            }
            let c = data
                .iter()
                .filter(|d| config.query.matches_market(&d.market))
                .map(|d| reports::contribute(d, config))
                .collect::<Result<Vec<_>>>()?;
            storage::create_json(&cache, &c)?;
            contributions.extend(c);
        }
    }
    let report = reports::finish(contributions, config)?;
    let path = store.root.join("results").join(format!(
        "{:020}-{}.json",
        store.state.generation,
        storage::fingerprint(&("evaluation-v5-control-versions", LIVE_INPUT_VERSION, config))?
    ));
    if path.exists() {
        anyhow::ensure!(
            storage::read_json::<Report>(&path)? == report,
            "同一版本结果冲突"
        );
    } else {
        storage::create_json(&path, &report)?;
    }
    Ok(report)
}
pub fn replay(store_root: &Path, source: &Path, config: &EvaluationConfig) -> Result<Report> {
    let mut store = Store::open(store_root)?;
    while store.poll(source, 65536)? > 0 {}
    publish(&store, config)
}
pub fn latest(root: &Path) -> Result<Report> {
    let mut paths = fs::read_dir(root.join("results"))?
        .map(|e| e.map(|e| e.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    paths.sort();
    storage::read_json(
        paths
            .last()
            .ok_or_else(|| anyhow::anyhow!("没有已发布结果"))?,
    )
}
pub fn window_config(
    config: &EvaluationConfig,
    days: u64,
    as_of_ns: i64,
) -> Result<EvaluationConfig> {
    anyhow::ensure!(
        days > 0 && days <= i64::MAX as u64 / 86_400_000_000_000,
        "days 越界"
    );
    let mut c = config.clone();
    c.query.window = Some(pm_evaluation::samples::Window {
        start_ns: as_of_ns
            .checked_sub(days as i64 * 86_400_000_000_000)
            .ok_or_else(|| anyhow::anyhow!("window overflow"))?,
        end_ns: as_of_ns,
    });
    c.validate()?;
    Ok(c)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecordPage {
    pub generation: u64,
    pub market_key: String,
    pub total_records: usize,
    pub next_offset: Option<usize>,
    pub rows: Vec<serde_json::Value>,
}
pub fn record_page(
    store: &Store,
    market_key: &str,
    offset: usize,
    limit: usize,
) -> Result<RecordPage> {
    anyhow::ensure!(limit > 0 && limit <= 1000, "limit 必须在 1..1000");
    let entry = store
        .state
        .markets
        .get(market_key)
        .ok_or_else(|| anyhow::anyhow!("unknown market key"))?;
    let records = store.journal(entry)?;
    let total = records.len();
    anyhow::ensure!(offset <= total, "offset 超过行数");
    let end = offset.saturating_add(limit).min(total);
    Ok(RecordPage {
        generation: store.state.generation,
        market_key: market_key.into(),
        total_records: total,
        next_offset: (end < total).then_some(end),
        rows: records.into_iter().skip(offset).take(limit).collect(),
    })
}
