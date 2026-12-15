use crate::{
    Result,
    data::Bar,
    error::ensure,
    numerics::{quantile_sorted, sorted_finite},
};
use ndarray::Array2;
use std::collections::{BTreeMap, VecDeque};

pub const EPS: f64 = 1e-12;
pub const RV_WINDOWS: [usize; 10] = [10, 30, 60, 120, 180, 240, 300, 900, 1800, 3600];
const RV_RATIOS: [(usize, usize); 9] = [
    (10, 60),
    (30, 120),
    (60, 300),
    (120, 300),
    (180, 300),
    (240, 300),
    (300, 900),
    (300, 3600),
    (60, 3600),
];
const MOMENTUM: [(usize, usize); 6] = [
    (60, 30),
    (60, 60),
    (120, 30),
    (120, 60),
    (300, 60),
    (300, 120),
];

#[derive(Clone, Debug)]
pub struct FeatureFrame {
    pub names: Vec<String>,
    pub values: Array2<f64>,
    pub jump_threshold: f64,
}

impl FeatureFrame {
    pub fn column_index(&self, name: &str) -> Result<usize> {
        self.names
            .iter()
            .position(|value| value == name)
            .ok_or_else(|| crate::ModelError::Invalid(format!("不支持的 RV 特征: {name}")))
    }

    pub fn select(&self, names: &[String]) -> Result<Array2<f64>> {
        let indices: Vec<_> = names
            .iter()
            .map(|name| self.column_index(name))
            .collect::<Result<_>>()?;
        Ok(Array2::from_shape_fn(
            (self.values.nrows(), names.len()),
            |(row, col)| self.values[(row, indices[col])],
        ))
    }
}

/// 输入为已归一化的一秒 OHLCV；保留特征列顺序、滚动窗口和训练缺失值。
pub fn build_feature_frame(
    data: &[Bar],
    horizon: usize,
    jump_threshold: Option<f64>,
) -> Result<FeatureFrame> {
    ensure(horizon > 0, "feature horizon 必须大于 0")?;
    let count = data.len();
    let log_price: Vec<_> = data.iter().map(|bar| bar.open.ln()).collect();
    let returns: Vec<_> = (0..count)
        .map(|index| {
            if index == 0 {
                f64::NAN
            } else {
                log_price[index] - log_price[index - 1]
            }
        })
        .collect();
    let squared: Vec<_> = returns.iter().map(|value| value * value).collect();
    let absolute: Vec<_> = returns.iter().map(|value| value.abs()).collect();
    let threshold = if let Some(value) = jump_threshold {
        ensure(
            value.is_finite() && value >= 0.0,
            "jump_threshold 必须是非负有限数",
        )?;
        value
    } else {
        let sorted = sorted_finite(&absolute);
        ensure(!sorted.is_empty(), "没有足够收益率计算 jump_threshold")?;
        quantile_sorted(&sorted, 0.99)
    };
    let mut windows = RV_WINDOWS.to_vec();
    if !windows.contains(&horizon) {
        windows.push(horizon);
    }
    let rv: BTreeMap<_, _> = windows
        .iter()
        .map(|window| {
            (
                *window,
                rolling_sum(&squared, *window)
                    .into_iter()
                    .map(|value| value / *window as f64)
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    let mut columns: Vec<(String, Vec<f64>)> = Vec::new();
    let mut put = |name: String, values: Vec<f64>| {
        if let Some(column) = columns.iter_mut().find(|column| column.0 == name) {
            column.1 = values;
        } else {
            columns.push((name, values));
        }
    };
    for window in &windows {
        put(format!("rv_{window}"), rv[window].clone());
        put(
            format!("log_rv_{window}"),
            rv[window].iter().map(|value| (value + EPS).ln()).collect(),
        );
    }
    for (left, right) in RV_RATIOS
        .into_iter()
        .chain([(horizon, 300), (horizon, 3600)])
    {
        put(
            format!("log_rv_ratio_{left}_{right}"),
            (0..count)
                .map(|index| ((rv[&left][index] + EPS) / (rv[&right][index] + EPS)).ln())
                .collect(),
        );
    }
    for (window, lag) in MOMENTUM {
        put(
            format!("dlog_rv_{window}_lag{lag}"),
            (0..count)
                .map(|index| {
                    if index < lag {
                        f64::NAN
                    } else {
                        (rv[&window][index] + EPS).ln() - (rv[&window][index - lag] + EPS).ln()
                    }
                })
                .collect(),
        );
    }
    for window in [60, 120, 300] {
        let path = rolling_sum(&absolute, window);
        let ret: Vec<_> = (0..count)
            .map(|index| {
                if index < window {
                    f64::NAN
                } else {
                    log_price[index] - log_price[index - window]
                }
            })
            .collect();
        put(format!("ret_{window}"), ret.clone());
        put(
            format!("abs_ret_{window}"),
            ret.iter().map(|value| value.abs()).collect(),
        );
        put(
            format!("trend_z_{window}"),
            (0..count)
                .map(|index| ret[index] / (rv[&window][index] * window as f64 + EPS).sqrt())
                .collect(),
        );
        put(
            format!("eff_{window}"),
            (0..count)
                .map(|index| ret[index].abs() / (path[index] + EPS))
                .collect(),
        );
        put(
            format!("chop_{window}"),
            (0..count)
                .map(|index| {
                    ((rv[&window][index] * window as f64 + EPS) / (ret[index] * ret[index] + EPS))
                        .ln()
                })
                .collect(),
        );
    }
    let jump_flag: Vec<_> = absolute
        .iter()
        .map(|value| if *value > threshold { 1.0 } else { 0.0 })
        .collect();
    let jump_rv: Vec<_> = squared
        .iter()
        .zip(&jump_flag)
        .map(|(value, flag)| value * flag)
        .collect();
    for window in [60, 120, 300] {
        let jump_sum = rolling_sum(&jump_rv, window);
        let rv_sum = rolling_sum(&squared, window);
        let abs_max = rolling_max(&absolute, window);
        put(
            format!("jump_count_{window}"),
            rolling_sum(&jump_flag, window),
        );
        put(
            format!("jump_share_{window}"),
            (0..count)
                .map(|index| jump_sum[index] / (rv_sum[index] + EPS))
                .collect(),
        );
        put(
            format!("zmax_{window}"),
            (0..count)
                .map(|index| abs_max[index] / (rv[&window][index] + EPS).sqrt())
                .collect(),
        );
    }
    let volumes: Vec<_> = data.iter().map(|bar| bar.volume).collect();
    let volume_sums: BTreeMap<_, _> = [60, 300, 900]
        .into_iter()
        .map(|window| (window, rolling_sum(&volumes, window)))
        .collect();
    for window in [60, 300, 900] {
        put(
            format!("log_volume_{window}"),
            volume_sums[&window]
                .iter()
                .map(|value| (value + EPS).ln())
                .collect(),
        );
    }
    for (left, right) in [(60, 300), (300, 900)] {
        put(
            format!("volume_ratio_{left}_{right}"),
            (0..count)
                .map(|index| {
                    ((volume_sums[&left][index] + EPS) / (volume_sums[&right][index] + EPS)).ln()
                })
                .collect(),
        );
    }
    let values = Array2::from_shape_fn((count, columns.len()), |(row, col)| columns[col].1[row]);
    Ok(FeatureFrame {
        names: columns.into_iter().map(|column| column.0).collect(),
        values,
        jump_threshold: threshold,
    })
}

pub fn build_target(data: &[Bar], horizon: usize) -> Result<Vec<f64>> {
    ensure(horizon > 0, "target horizon 必须大于 0")?;
    let log: Vec<_> = data.iter().map(|bar| bar.open.ln()).collect();
    let squared: Vec<_> = (0..data.len())
        .map(|index| {
            if index == 0 {
                f64::NAN
            } else {
                (log[index] - log[index - 1]).powi(2)
            }
        })
        .collect();
    let sums = rolling_sum(&squared, horizon);
    Ok((0..data.len())
        .map(|index| {
            if index + horizon >= data.len() {
                f64::NAN
            } else {
                ((sums[index + horizon] / horizon as f64 + EPS)
                    / (sums[index] / horizon as f64 + EPS))
                    .ln()
            }
        })
        .collect())
}

pub fn build_rv_features(
    data: &[Bar],
    horizon: usize,
    jump_threshold: f64,
) -> Result<BTreeMap<String, f64>> {
    ensure(
        data.len() > 3600.max(horizon),
        "RV 特征至少需要 max(3600, horizon)+1 个价格点",
    )?;
    ensure(horizon > 0, "feature horizon 必须大于 0")?;
    ensure(
        jump_threshold.is_finite() && jump_threshold >= 0.0,
        "jump_threshold 必须是非负有限数",
    )?;
    let log_price: Vec<_> = data.iter().map(|bar| bar.open.ln()).collect();
    let returns: Vec<_> = std::iter::once(f64::NAN)
        .chain(log_price.windows(2).map(|p| p[1] - p[0]))
        .collect();
    let squared: Vec<_> = returns.iter().map(|r| r * r).collect();
    let absolute: Vec<_> = returns.iter().map(|r| r.abs()).collect();
    let last = data.len() - 1;
    // 仍从历史起点累计 Kahan 补偿，仅保留末尾与动量所需行，保持批量/Python 数值口径。
    let mut windows = RV_WINDOWS.to_vec();
    if !windows.contains(&horizon) {
        windows.push(horizon);
    }
    let sums: BTreeMap<_, _> = windows
        .iter()
        .map(|&w| (w, rolling_sum_tail(&squared, w, 121)))
        .collect();
    let rv = |w: usize, lag: usize| sums[&w][120 - lag] / w as f64;
    let mut features = BTreeMap::new();
    for &w in &windows {
        features.insert(format!("rv_{w}"), rv(w, 0));
        features.insert(format!("log_rv_{w}"), (rv(w, 0) + EPS).ln());
    }
    for (left, right) in RV_RATIOS
        .into_iter()
        .chain([(horizon, 300), (horizon, 3600)])
    {
        features.insert(
            format!("log_rv_ratio_{left}_{right}"),
            ((rv(left, 0) + EPS) / (rv(right, 0) + EPS)).ln(),
        );
    }
    for (w, lag) in MOMENTUM {
        features.insert(
            format!("dlog_rv_{w}_lag{lag}"),
            (rv(w, 0) + EPS).ln() - (rv(w, lag) + EPS).ln(),
        );
    }
    let flags: Vec<_> = absolute
        .iter()
        .map(|&r| if r > jump_threshold { 1.0 } else { 0.0 })
        .collect();
    let jumps: Vec<_> = squared.iter().zip(&flags).map(|(r, f)| r * f).collect();
    for w in [60, 120, 300] {
        let ret = log_price[last] - log_price[last - w];
        let path = rolling_sum_tail(&absolute, w, 1)[0];
        features.insert(format!("ret_{w}"), ret);
        features.insert(format!("abs_ret_{w}"), ret.abs());
        features.insert(
            format!("trend_z_{w}"),
            ret / (rv(w, 0) * w as f64 + EPS).sqrt(),
        );
        features.insert(format!("eff_{w}"), ret.abs() / (path + EPS));
        features.insert(
            format!("chop_{w}"),
            ((rv(w, 0) * w as f64 + EPS) / (ret * ret + EPS)).ln(),
        );
        features.insert(format!("jump_count_{w}"), rolling_sum_tail(&flags, w, 1)[0]);
        features.insert(
            format!("jump_share_{w}"),
            rolling_sum_tail(&jumps, w, 1)[0] / (sums[&w][120] + EPS),
        );
        let tail = &absolute[data.len() - w..];
        let maximum = if tail.iter().all(|r| r.is_finite()) {
            tail.iter().copied().fold(f64::NEG_INFINITY, f64::max)
        } else {
            f64::NAN
        };
        features.insert(format!("zmax_{w}"), maximum / (rv(w, 0) + EPS).sqrt());
    }
    let volumes: Vec<_> = data.iter().map(|b| b.volume).collect();
    let volume_sums: BTreeMap<_, _> = [60, 300, 900]
        .into_iter()
        .map(|w| (w, rolling_sum_tail(&volumes, w, 1)[0]))
        .collect();
    for w in [60, 300, 900] {
        features.insert(format!("log_volume_{w}"), (volume_sums[&w] + EPS).ln());
    }
    for (left, right) in [(60, 300), (300, 900)] {
        features.insert(
            format!("volume_ratio_{left}_{right}"),
            ((volume_sums[&left] + EPS) / (volume_sums[&right] + EPS)).ln(),
        );
    }
    Ok(features)
}

/// 同一次 RV 更新的相邻期限共享公共特征；独立保留各模型的跳跃阈值。
/// 滚动求和仍从相同历史起点执行，避免改变 Kahan 舍入和树模型分支。
pub(crate) fn build_rv_feature_rows(
    data: &[Bar],
    models: &[(usize, f64)],
) -> Result<Vec<BTreeMap<String, f64>>> {
    let mut common = BTreeMap::new();
    let mut extra_sums = BTreeMap::new();
    let mut squared = None;
    let mut rows = Vec::with_capacity(models.len());
    for &(horizon, threshold) in models {
        ensure(
            horizon > 0 && data.len() > 3600.max(horizon),
            "RV 特征历史不足",
        )?;
        let key = threshold.to_bits();
        if let std::collections::btree_map::Entry::Vacant(entry) = common.entry(key) {
            entry.insert(build_rv_features(data, 300, threshold)?);
        }
        let mut features = common[&key].clone();
        features.remove("log_rv_ratio_300_300");
        if !RV_WINDOWS.contains(&horizon) {
            let squared = squared.get_or_insert_with(|| {
                let log: Vec<_> = data.iter().map(|b| b.open.ln()).collect();
                std::iter::once(f64::NAN)
                    .chain(log.windows(2).map(|p| (p[1] - p[0]).powi(2)))
                    .collect::<Vec<_>>()
            });
            let value = *extra_sums
                .entry(horizon)
                .or_insert_with(|| rolling_sum_tail(squared, horizon, 1)[0] / horizon as f64);
            features.insert(format!("rv_{horizon}"), value);
            features.insert(format!("log_rv_{horizon}"), (value + EPS).ln());
        }
        let value = features[&format!("rv_{horizon}")];
        for right in [300, 3600] {
            let denominator = features[&format!("rv_{right}")];
            features.insert(
                format!("log_rv_ratio_{horizon}_{right}"),
                ((value + EPS) / (denominator + EPS)).ln(),
            );
        }
        rows.push(features);
    }
    Ok(rows)
}

pub(crate) fn rolling_sum(values: &[f64], window: usize) -> Vec<f64> {
    rolling_sum_tail(values, window, values.len())
}

fn rolling_sum_tail(values: &[f64], window: usize, count: usize) -> Vec<f64> {
    let mut sum = 0.0;
    let mut add_compensation = 0.0;
    let mut remove_compensation = 0.0;
    let mut valid = 0;
    let mut consecutive_same = 0;
    let mut previous = f64::NAN;
    let mut result = Vec::with_capacity(count);
    for (index, value) in values.iter().enumerate() {
        if index >= window && values[index - window].is_finite() {
            let adjusted = -values[index - window] - remove_compensation;
            let next = sum + adjusted;
            remove_compensation = (next - sum) - adjusted;
            sum = next;
            valid -= 1;
        }
        if value.is_finite() {
            let adjusted = *value - add_compensation;
            let next = sum + adjusted;
            add_compensation = (next - sum) - adjusted;
            sum = next;
            valid += 1;
            consecutive_same = if *value == previous {
                consecutive_same + 1
            } else {
                1
            };
            previous = *value;
        }
        // pandas 对全相同窗口使用精确乘积；残差会打破树模型的特征相等关系。
        let value = if valid != window {
            f64::NAN
        } else if consecutive_same >= valid {
            previous * valid as f64
        } else {
            sum
        };
        if index >= values.len() - count {
            result.push(value);
        }
    }
    result
}

fn rolling_max(values: &[f64], window: usize) -> Vec<f64> {
    let mut queue = VecDeque::<usize>::new();
    let mut valid = 0;
    let mut result = Vec::with_capacity(values.len());
    for (index, value) in values.iter().enumerate() {
        if index >= window && values[index - window].is_finite() {
            valid -= 1;
        }
        while queue.front().is_some_and(|front| *front + window <= index) {
            queue.pop_front();
        }
        if value.is_finite() {
            valid += 1;
            while queue.back().is_some_and(|back| values[*back] <= *value) {
                queue.pop_back();
            }
            queue.push_back(index);
        }
        result.push(if valid == window {
            values[*queue.front().expect("非空有效窗口")]
        } else {
            f64::NAN
        });
    }
    result
}

#[cfg(test)]
mod shared_feature_tests {
    use super::*;

    #[test]
    #[ignore = "release 双期限特征性能对照"]
    fn compare_shared_horizon_cost() {
        use std::{hint::black_box, time::Instant};
        let data: Vec<_> = (0..4000)
            .map(|i| Bar {
                timestamp_ns: i * 1_000_000_000,
                open: 100.0 * (0.002 * (i as f64 / 13.0).sin()).exp(),
                volume: (i as f64 / 17.0).sin().abs(),

                close: None,
                range_sq: None,
                trades: None,
                taker_buy_volume: None,
            })
            .collect();
        let models = [(30, 0.0001), (60, 0.0001)];
        let mut separate = 0;
        let mut shared = 0;
        for _ in 0..200 {
            let start = Instant::now();
            for &(h, t) in &models {
                black_box(build_rv_features(black_box(&data), h, t).unwrap());
            }
            separate += start.elapsed().as_nanos();
            let start = Instant::now();
            black_box(build_rv_feature_rows(black_box(&data), &models).unwrap());
            shared += start.elapsed().as_nanos();
        }
        println!(
            "separate_mean_ns={}, shared_mean_ns={}, speedup={:.2}",
            separate / 200,
            shared / 200,
            separate as f64 / shared as f64
        );
    }

    #[test]
    fn shared_horizons_preserve_every_feature_bit() {
        let mut data: Vec<_> = (0..4000)
            .map(|i| Bar {
                timestamp_ns: i * 1_000_000_000,
                open: 100.0 * (0.002 * (i as f64 / 13.0).sin()).exp(),
                volume: (i as f64 / 17.0).sin().abs(),

                close: None,
                range_sq: None,
                trades: None,
                taker_buy_volume: None,
            })
            .collect();
        let models = [
            (10, 0.0001),
            (45, 0.0001),
            (60, 0.0002),
            (300, 0.0001),
            (3601, 0.0),
        ];
        for constant in [false, true] {
            if constant {
                for b in &mut data[3700..] {
                    b.open = 100.0;
                    b.volume = 0.1;
                }
            }
            for len in [3602, 3800, 4000] {
                let rows = build_rv_feature_rows(&data[..len], &models).unwrap();
                for ((h, t), row) in models.iter().zip(rows) {
                    let expected = build_rv_features(&data[..len], *h, *t).unwrap();
                    assert_eq!(
                        row.keys().collect::<Vec<_>>(),
                        expected.keys().collect::<Vec<_>>()
                    );
                    for (name, value) in row {
                        assert!(
                            value.to_bits() == expected[&name].to_bits()
                                || (value.is_nan() && expected[&name].is_nan()),
                            "{name}, h={h}, len={len}"
                        );
                    }
                }
            }
        }
    }
}

// 独立加/减补偿与 pandas rolling sum 的 Kahan 口径一致，避免长训练序列累积误差。
