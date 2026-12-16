use crate::config::RuntimeConfig;
use anyhow::{Result, ensure};
use pm_contracts::CanonicalEvent;
use pm_models::{data::Bar, engine::PricingEngine};

/// 仅请求已闭合的一秒柱，返回包含两端的毫秒区间。
pub fn history_range(
    required: usize,
    latest_ns: Option<i64>,
    now_ns: i64,
) -> Result<Option<(i64, i64)>> {
    ensure!(required > 0, "模型历史长度为零");
    let end = (now_ns / 1_000_000_000 - 1) * 1000;
    let oldest = end
        .checked_sub(
            i64::try_from(required - 1)?
                .checked_mul(1000)
                .ok_or_else(|| anyhow::anyhow!("历史长度溢出"))?,
        )
        .ok_or_else(|| anyhow::anyhow!("历史起点溢出"))?;
    ensure!(oldest >= 0, "历史起点在 Unix epoch 之前");
    let start = latest_ns
        .map(|v| v / 1_000_000)
        .filter(|v| *v >= oldest)
        .map_or(oldest, |v| v + 1000);
    Ok((start <= end).then_some((start, end)))
}
pub async fn prepare(
    pricing: &mut PricingEngine,
    config: &RuntimeConfig,
    now_ns: i64,
) -> Result<usize> {
    let bars = fetch_history(
        config,
        pricing.required_history_rows(),
        pricing.latest_bar_timestamp_ns(),
        now_ns,
    )
    .await?;
    apply_history(pricing, config, bars)
}

pub(crate) fn apply_history(
    pricing: &mut PricingEngine,
    config: &RuntimeConfig,
    bars: Vec<Bar>,
) -> Result<usize> {
    if bars.is_empty() {
        return Ok(0);
    }
    let count = bars.len();
    for bar in bars {
        pricing.update_bar(bar)?;
    }
    ensure!(pricing.rv_runtime.history_ready(), "历史预热后仍未就绪");
    if config.factor_models.rv_mode == crate::factor_models::RvMode::Legacy {
        pricing.update_prediction(300.0)?;
    }
    Ok(count)
}

pub async fn prepare_factor_history(
    config: &RuntimeConfig,
    app: &pm_market_data::MarketDataApplication,
    now_ns: i64,
) -> Result<usize> {
    let events = fetch_factor_history(config, now_ns).await?;
    if !events.is_empty() {
        app.seed_factor_bars(&events)?;
    }
    Ok(events.len())
}

pub(crate) async fn fetch_factor_history(
    config: &RuntimeConfig,
    now_ns: i64,
) -> Result<Vec<pm_market_data::NormalizedEvent>> {
    let plan = config.factors.compile()?;
    let mut required = 0;
    for (key, retention) in &plan.retention {
        if key.kind != pm_contracts::factors::InputKind::Bar {
            continue;
        }
        ensure!(
            key.period_ns == Some(1_000_000_000),
            "runtime factor warmup requires one-second bars"
        );
        required = required
            .max(retention.rows)
            .max((retention.duration_ns / 1_000_000_000) as usize + 1);
    }
    if required == 0 {
        return Ok(Vec::new());
    }
    fetch_events(config, required, None, now_ns).await
}
pub(crate) async fn fetch_history(
    config: &RuntimeConfig,
    required: usize,
    latest: Option<i64>,
    now_ns: i64,
) -> Result<Vec<Bar>> {
    Ok(fetch_events(config, required, latest, now_ns)
        .await?
        .iter()
        .map(|record| {
            let CanonicalEvent::Bar(b) = &record.event else {
                unreachable!("backfill 只返回 Bar")
            };
            Bar::from(b)
        })
        .collect())
}

async fn fetch_events(
    config: &RuntimeConfig,
    required: usize,
    latest: Option<i64>,
    now_ns: i64,
) -> Result<Vec<pm_market_data::NormalizedEvent>> {
    let data = config.data()?;
    let binance = data.binance.expect("配置边界已要求 Binance");
    let Some((start, end)) = history_range(required, latest, now_ns)? else {
        return Ok(Vec::new());
    };
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_millis(
            config.runtime_timing.warmup_request_timeout_ms,
        ))
        .build()?;
    let events = pm_market_data::sources::binance::backfill(
        &client,
        &binance.rest_url,
        &format!("{}usdt", config.symbol),
        start,
        end,
    )
    .await?;
    if let Some(directory) = config.state_dir.as_ref().or(config.log_dir.as_ref()) {
        use std::io::Write;
        std::fs::create_dir_all(directory)?;
        let path = directory.join(format!("warmup-{now_ns}.csv"));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        // 每次启动保留实际REST预热输入；不覆盖前一run，也不再下载历史重建。
        for record in &events {
            let CanonicalEvent::Bar(b) = &record.event else {
                unreachable!("backfill只返回Bar")
            };
            writeln!(
                file,
                "{},{},{},{}",
                b.envelope.ts_event_ns / 1_000_000,
                b.open_price,
                b.volume,
                b.close_price
                    .ok_or_else(|| anyhow::anyhow!("预热柱缺少close"))?
            )?;
        }
        file.sync_all()?;
    }
    Ok(events)
}
