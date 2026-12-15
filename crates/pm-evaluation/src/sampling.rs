use crate::samples::MarketData;
use anyhow::{Context, Result, ensure};

pub fn identity(interval_ms: u64) -> String {
    if interval_ms == 0 {
        "event".into()
    } else {
        format!("last_{interval_ms}ms_market_timestamp_v1")
    }
}

pub fn interval_ms(source: &str) -> Result<Option<u64>> {
    if let Some(previous) = source.strip_prefix("last_") {
        Ok(Some(
            previous
                .split_once("ms_market_timestamp_v1")
                .context("未知采样规则")?
                .0
                .parse()?,
        ))
    } else if let Some(previous) = source.strip_prefix("grid_") {
        Ok(Some(
            previous
                .strip_suffix("ms")
                .context("未知采样规则")?
                .parse()?,
        ))
    } else {
        Ok(None)
    }
}

/// 与 Python market_state 相同：按输入时间分桶，保留桶内最后一条。
/// 不改写实际评估时钟；后续报价同样保留每桶末条的真实时间，禁止前视。
pub fn resample(data: &mut MarketData, interval_ms: u64) -> Result<()> {
    ensure!(
        matches!(interval_ms, 10 | 50 | 100),
        "评价采样仅支持 10ms、50ms 或 100ms"
    );
    let label = identity(interval_ms);
    data.quotes.sort_by_key(|q| q.timestamp_ns);
    let mut quotes = Vec::with_capacity(data.quotes.len().min(6001));
    let mut quote_bucket = None;
    for quote in std::mem::take(&mut data.quotes) {
        let bucket = quote
            .timestamp_ns
            .div_euclid(interval_ms as i64 * 1_000_000);
        if quote_bucket == Some(bucket) {
            quotes.pop();
        }
        quote_bucket = Some(bucket);
        quotes.push(quote);
    }
    data.quotes = quotes;
    let source = &data.market.identity.sampling;
    if source == &label || source.starts_with(&format!("{label};source=")) {
        return Ok(());
    }
    let previous = self::interval_ms(source)?;
    if let Some(previous) = previous {
        ensure!(
            previous > 0 && interval_ms >= previous && interval_ms.is_multiple_of(previous),
            "不能从较粗或不兼容的采样数据恢复目标时间桶"
        );
    }
    // 归档按时间/ID 排序；同一评估时刻必须恢复实际回调顺序，不能按字符串 ID 选末条。
    data.samples
        .sort_by_key(|s| (s.timestamp_ns, s.source_sequence));
    let mut sampled = Vec::with_capacity(data.samples.len());
    let mut last_bucket = None;
    let mut last_timestamp = i64::MIN;
    for sample in std::mem::take(&mut data.samples) {
        let timestamp = sample.input_timestamp_ns;
        let bucket = timestamp.div_euclid(interval_ms as i64 * 1_000_000);
        if timestamp < last_timestamp {
            continue;
        }
        if last_bucket == Some(bucket) {
            sampled.pop();
        }
        sampled.push(sample);
        last_bucket = Some(bucket);
        last_timestamp = timestamp;
    }
    data.samples = sampled;
    data.samples
        .sort_by(|a, b| (a.timestamp_ns, &a.id).cmp(&(b.timestamp_ns, &b.id)));
    data.market.identity.sampling = format!("{label};source={source}");
    Ok(())
}
