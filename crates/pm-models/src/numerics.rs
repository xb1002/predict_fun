use crate::{Result, error::ensure};

pub(crate) fn sorted_finite(values: &[f64]) -> Vec<f64> {
    let mut result: Vec<_> = values
        .iter()
        .copied()
        .filter(|value| value.is_finite())
        .collect();
    result.sort_by(f64::total_cmp);
    result
}

pub(crate) fn quantile_sorted(values: &[f64], probability: f64) -> f64 {
    let index = (values.len() - 1) as f64 * probability;
    let left = index.floor() as usize;
    let right = (left + 1).min(values.len() - 1);
    let fraction = index - left as f64;
    // NumPy 的线性插值在右半区从右端计算，减少消减误差。
    if fraction >= 0.5 {
        values[right] - (values[right] - values[left]) * (1.0 - fraction)
    } else {
        values[left] + (values[right] - values[left]) * fraction
    }
}

pub(crate) fn linspace(count: usize) -> Vec<f64> {
    if count == 1 {
        vec![0.0]
    } else {
        (0..count)
            .map(|index| {
                if index == count - 1 {
                    1.0
                } else {
                    index as f64 * (1.0 / (count - 1) as f64)
                }
            })
            .collect()
    }
}

pub(crate) fn interp(x: f64, values: &[f64], probabilities: &[f64], low: f64, high: f64) -> f64 {
    if x.is_nan() {
        return f64::NAN;
    }
    if x < values[0] {
        return low;
    }
    if x > values[values.len() - 1] {
        return high;
    }
    let upper = values.partition_point(|value| *value <= x);
    if upper == values.len() {
        return probabilities[upper - 1];
    }
    if upper == 0 {
        return probabilities[0];
    }
    let left = upper - 1;
    probabilities[left]
        + (x - values[left]) / (values[upper] - values[left])
            * (probabilities[upper] - probabilities[left])
}

pub(crate) fn unique_grid(
    values: &[f64],
    probabilities: &[f64],
    midpoint: bool,
) -> (Vec<f64>, Vec<f64>) {
    let mut unique = Vec::new();
    let mut cdf = Vec::new();
    let mut index = 0;
    while index < values.len() {
        let start = index;
        while index + 1 < values.len() && values[index + 1] == values[start] {
            index += 1;
        }
        unique.push(values[start]);
        cdf.push(if midpoint {
            0.5 * (probabilities[start] + probabilities[index])
        } else {
            probabilities[index]
        });
        index += 1;
    }
    (unique, cdf)
}

pub(crate) fn positive_finite(value: f64, name: &str) -> Result<()> {
    ensure(
        value.is_finite() && value > 0.0,
        format!("{name} 必须是有限正数"),
    )
}

pub(crate) fn nonnegative_finite(value: f64, name: &str) -> Result<()> {
    ensure(
        value.is_finite() && value >= 0.0,
        format!("{name} 必须是有限非负数"),
    )
}
