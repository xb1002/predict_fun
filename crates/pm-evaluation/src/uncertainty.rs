use crate::{
    reports::{Contribution, EvaluationConfig},
    samples::Weighting,
};
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Interval {
    pub low: Option<f64>,
    pub high: Option<f64>,
    pub effective_markets: usize,
    pub valid_replicates: usize,
    pub unavailable_reason: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct DelayIntervals {
    pub delay_ms: i64,
    pub gross_ev: Interval,
    pub net_ev: Interval,
    pub paired_quote_loss: Interval,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct CellIntervals {
    pub method: String,
    pub seed: u64,
    pub repeats: usize,
    pub brier_advantage: Interval,
    pub log_loss_advantage: Interval,
    pub delays: Vec<DelayIntervals>,
}
type Moment = (f64, f64);
fn weighted(value: f64, n: u64, w: Weighting) -> Moment {
    if n == 0 {
        (0.0, 0.0)
    } else if w == Weighting::Slug {
        (value / n as f64, 1.0)
    } else {
        (value, n as f64)
    }
}
fn finish_interval(mut values: Vec<f64>, effective: usize, enabled: bool) -> Interval {
    values.sort_by(f64::total_cmp);
    let quantile = |q: f64| {
        let p = (values.len() - 1) as f64 * q;
        let lo = p.floor() as usize;
        let hi = p.ceil() as usize;
        values[lo] + (values[hi] - values[lo]) * (p - lo as f64)
    };
    Interval {
        low: (!values.is_empty()).then(|| quantile(0.025)),
        high: (!values.is_empty()).then(|| quantile(0.975)),
        effective_markets: effective,
        valid_replicates: values.len(),
        unavailable_reason: if !enabled {
            Some("bootstrap_disabled_or_metric_unavailable".into())
        } else if effective < 2 {
            Some("fewer_than_two_markets".into())
        } else if values.is_empty() {
            Some("no_valid_replicates".into())
        } else {
            None
        },
    }
}

fn intervals<const N: usize>(
    moments: &[[Moment; N]],
    draws: &[Vec<usize>],
    enabled: [bool; N],
) -> [Interval; N] {
    let effective: [usize; N] =
        std::array::from_fn(|j| moments.iter().filter(|row| row[j].1 > 0.0).count());
    let active: [bool; N] = std::array::from_fn(|j| enabled[j] && effective[j] >= 2);
    let mut values: [Vec<f64>; N] = std::array::from_fn(|_| Vec::new());
    if active.iter().any(|&v| v) {
        for sample in draws {
            let mut sums = [(0.0, 0.0); N];
            for &i in sample {
                for j in 0..N {
                    if active[j] {
                        sums[j].0 += moments[i][j].0;
                        sums[j].1 += moments[i][j].1;
                    }
                }
            }
            for j in 0..N {
                if active[j] && sums[j].1 > 0.0 {
                    values[j].push(sums[j].0 / sums[j].1);
                }
            }
        }
    }
    let mut values = values.into_iter();
    std::array::from_fn(|j| finish_interval(values.next().unwrap(), effective[j], enabled[j]))
}
/// 所有指标共用同一批市场抽样索引；配对差先在市场内构造。
pub fn cells(markets: &[Contribution], config: &EvaluationConfig) -> Vec<CellIntervals> {
    selected_cells(
        &markets.iter().collect::<Vec<_>>(),
        config,
        &(0..config.selections.len()).collect::<Vec<_>>(),
    )
}
pub(crate) fn selected_cells(
    markets: &[&Contribution],
    config: &EvaluationConfig,
    indices: &[usize],
) -> Vec<CellIntervals> {
    let mut rng = StdRng::seed_from_u64(config.bootstrap_seed);
    let draws = (0..config.bootstrap_repeats)
        .map(|_| {
            (0..markets.len())
                .map(|_| rng.random_range(0..markets.len()))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    indices
        .iter()
        .map(|&i| {
            let s = &config.selections[i];
            let moments = markets
                .iter()
                .map(|m| {
                    let p = &m.probabilities[i];
                    [
                        weighted(p.market.brier - p.model.brier, p.model.rows, s.weighting),
                        weighted(
                            p.market.log_loss - p.model.log_loss,
                            p.model.rows,
                            s.weighting,
                        ),
                    ]
                })
                .collect::<Vec<_>>();
            let enabled = config.bootstrap_repeats > 0;
            let [brier, logs] = intervals(&moments, &draws, [enabled; 2]);
            CellIntervals {
                method: "paired_slug_cluster_percentile_95; StdRng rand-0.9".into(),
                seed: config.bootstrap_seed,
                repeats: config.bootstrap_repeats,
                brier_advantage: brier,
                log_loss_advantage: logs,
                delays: config
                    .delays_ms
                    .iter()
                    .enumerate()
                    .map(|(j, &delay)| {
                        let moments = markets
                            .iter()
                            .map(|m| {
                                let e = &m.ev[i][j];
                                [
                                    weighted(e.gross, e.realised, s.weighting),
                                    weighted(e.net, e.realised, s.weighting),
                                    weighted(e.paired_loss, e.pairs, s.weighting),
                                ]
                            })
                            .collect::<Vec<_>>();
                        let [gross, net, loss] = intervals(
                            &moments,
                            &draws,
                            [enabled, enabled && config.fee.is_some(), enabled],
                        );
                        DelayIntervals {
                            delay_ms: delay,
                            gross_ev: gross,
                            net_ev: net,
                            paired_quote_loss: loss,
                        }
                    })
                    .collect(),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(moments: &[Moment], draws: &[Vec<usize>], enabled: bool) -> Interval {
        let effective = moments.iter().filter(|(_, n)| *n > 0.0).count();
        let mut values = vec![];
        if effective >= 2 && enabled {
            for sample in draws {
                let (sum, n) = sample.iter().fold((0.0, 0.0), |(sum, n), &i| {
                    (sum + moments[i].0, n + moments[i].1)
                });
                if n > 0.0 {
                    values.push(sum / n);
                }
            }
        }
        finish_interval(values, effective, enabled)
    }

    #[test]
    fn paired_pass_preserves_each_metric_sampling_and_float_order() {
        let mut rng = StdRng::seed_from_u64(42);
        for n in [0, 1, 2, 37] {
            let moments: Vec<_> = (0..n)
                .map(|i| {
                    [
                        ((i as f64 - 15.0) / 7.0, if i % 3 == 0 { 0.0 } else { 1.0 }),
                        (i as f64 * 0.013, i as f64),
                        (-0.0, if i == 0 { 1.0 } else { 0.0 }),
                    ]
                })
                .collect();
            let draws: Vec<_> = (0..53)
                .map(|_| (0..n).map(|_| rng.random_range(0..n)).collect::<Vec<_>>())
                .collect();
            for enabled in [[true; 3], [false; 3], [true, false, true]] {
                let actual = intervals(&moments, &draws, enabled);
                for j in 0..3 {
                    let column: Vec<_> = moments.iter().map(|v| v[j]).collect();
                    assert_eq!(actual[j], reference(&column, &draws, enabled[j]));
                }
            }
        }
    }
}
