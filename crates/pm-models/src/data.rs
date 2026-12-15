use crate::{ModelError, NS_PER_SECOND, Result, error::ensure};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path};

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct Bar {
    pub timestamp_ns: i64,
    pub open: f64,
    pub volume: f64,
    #[serde(default)]
    pub close: Option<f64>,
    #[serde(default)]
    pub range_sq: Option<f64>,
    #[serde(default)]
    pub trades: Option<u64>,
    #[serde(default)]
    pub taker_buy_volume: Option<f64>,
}

impl From<&pm_contracts::BarEvent> for Bar {
    fn from(bar: &pm_contracts::BarEvent) -> Self {
        Self {
            timestamp_ns: bar.envelope.ts_event_ns,
            open: bar.open_price,
            volume: bar.volume,
            close: bar.close_price,
            range_sq: bar.range_sq,
            trades: bar.trades,
            taker_buy_volume: bar.taker_buy_volume,
        }
    }
}

impl Bar {
    pub fn validate_count_mark(&self) -> Result<()> {
        ensure(
            self.open.is_finite()
                && self.open > 0.0
                && self.volume.is_finite()
                && self.volume >= 0.0
                && self.close.is_some_and(|v| v.is_finite() && v > 0.0)
                && self.range_sq.is_some_and(|v| v.is_finite() && v >= 0.0)
                && self.trades.is_some()
                && self
                    .taker_buy_volume
                    .is_some_and(|v| v.is_finite() && v >= 0.0 && v <= self.volume),
            "count/mark RV requires valid close, range_sq, trades and taker_buy_volume",
        )
    }
}

/// 原始 OHLCV 边界：去掉非有限价格、非有限成交量置零，稳定保留重复时间的最后一条。
pub fn normalize_ohlcv(rows: impl IntoIterator<Item = Bar>) -> Result<Vec<Bar>> {
    let mut by_timestamp = BTreeMap::new();
    for mut row in rows {
        if !row.open.is_finite() {
            continue;
        }
        if !row.volume.is_finite() {
            row.volume = 0.0;
        }
        by_timestamp.insert(row.timestamp_ns, row);
    }
    let result: Vec<Bar> = by_timestamp.into_values().collect();
    ensure(
        result.iter().all(|row| row.open > 0.0),
        "OHLCV open 必须全部大于 0",
    )?;
    ensure(
        result.windows(2).all(|pair| {
            i128::from(pair[1].timestamp_ns) - i128::from(pair[0].timestamp_ns)
                == i128::from(NS_PER_SECOND)
        }),
        "OHLCV 必须是连续的 1 秒数据",
    )?;
    Ok(result)
}

/// Binance 无表头 CSV 的第 0/1/5 列；输入时间单位为微秒。
pub fn read_binance_ohlcv_csv(path: impl AsRef<Path>) -> Result<Vec<Bar>> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .from_path(path)?;
    let mut rows = Vec::new();
    for (index, record) in reader.records().enumerate() {
        let record = record?;
        let parse = |column: usize| -> Result<&str> {
            record.get(column).ok_or_else(|| {
                ModelError::Invalid(format!("CSV 第 {} 行缺少第 {column} 列", index + 1))
            })
        };
        let micros: i64 = parse(0)?
            .parse()
            .map_err(|error| ModelError::external("CSV timestamp", error))?;
        let timestamp_ns = micros
            .checked_mul(1000)
            .ok_or_else(|| ModelError::Invalid("CSV 时间戳乘纳秒系数溢出".into()))?;
        let open = parse(1)?
            .parse()
            .map_err(|error| ModelError::external("CSV open", error))?;
        let volume = parse(5)?
            .parse()
            .map_err(|error| ModelError::external("CSV volume", error))?;
        rows.push(Bar {
            timestamp_ns,
            open,
            volume,
            close: Some(
                parse(4)?
                    .parse()
                    .map_err(|e| ModelError::external("CSV close", e))?,
            ),
            range_sq: Some(
                (parse(2)?
                    .parse::<f64>()
                    .map_err(|e| ModelError::external("CSV high", e))?
                    / parse(3)?
                        .parse::<f64>()
                        .map_err(|e| ModelError::external("CSV low", e))?)
                .ln()
                .powi(2),
            ),
            trades: record
                .get(8)
                .filter(|s| !s.is_empty())
                .map(|s| s.parse().map_err(|e| ModelError::external("CSV trades", e)))
                .transpose()?,
            taker_buy_volume: record
                .get(9)
                .filter(|s| !s.is_empty())
                .map(|s| {
                    s.parse()
                        .map_err(|e| ModelError::external("CSV taker buy volume", e))
                })
                .transpose()?,
        });
    }
    normalize_ohlcv(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn old_bars_remain_readable_but_cannot_feed_count_mark() {
        let old: Bar = serde_json::from_str(r#"{"timestamp_ns":0,"open":10,"volume":2}"#).unwrap();
        assert!(old.validate_count_mark().is_err());
        let complete = Bar {
            close: Some(10.),
            range_sq: Some(0.),
            trades: Some(0),
            taker_buy_volume: Some(1.),
            ..old
        };
        complete.validate_count_mark().unwrap();
        assert!(
            Bar {
                taker_buy_volume: Some(3.),
                ..complete
            }
            .validate_count_mark()
            .is_err()
        );
    }
}
