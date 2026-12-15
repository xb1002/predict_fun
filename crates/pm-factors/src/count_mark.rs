//! 冻结 count/mark 的 float32 输入；时点始终为最后已闭合秒线。
use crate::{engine::Factor, store::DataView, *};
use pm_contracts::{BarEvent, CanonicalEvent, Validate};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

const EPS: f64 = 1e-12;
pub const NODES: [usize; 6] = [30, 60, 120, 180, 240, 300];

#[derive(Clone, Debug)]
pub struct Features {
    pub count: [f32; 56],
    pub mark: [f32; 62],
    pub rates: [f32; 6],
    pub count_before_cast: [f64; 56],
    pub mark_before_cast: [f64; 62],
    pub rates_before_cast: [f64; 6],
}

impl Features {
    pub fn column(&self, node: usize, column: usize) -> f32 {
        match column {
            0 => NODES[node] as f32,
            1 => self.rates[node],
            i if i < 56 => self.count[i],
            i => self.mark[i - 56],
        }
    }
}

fn total(values: impl IntoIterator<Item = f64>) -> f64 {
    crate::rv::sum(values)
}
fn ratio(a: f64, b: f64) -> f64 {
    if b > 0.0 { a / b } else { 0.0 }
}
fn mean(values: &[f64]) -> f64 {
    total(values.iter().copied()) / values.len() as f64
}
fn correlation(x: &[f64], y: &[f64]) -> f64 {
    let mx = mean(x);
    let my = mean(y);
    let vx = (mean(&x.iter().map(|v| v * v).collect::<Vec<_>>()) - mx * mx).max(0.0);
    let vy = (mean(&y.iter().map(|v| v * v).collect::<Vec<_>>()) - my * my).max(0.0);
    let cov = total(x.iter().zip(y).map(|(a, b)| a * b)) / x.len() as f64 - mx * my;
    ratio(cov, (vx * vy).sqrt()).clamp(-1.0, 1.0)
}

pub fn compute(bars: &[&BarEvent], jump: f64) -> Result<Features> {
    ensure(bars.len() == 3601, "count/mark requires 3601 closed bars")?;
    ensure(
        jump.is_finite() && jump >= 0.,
        "invalid count/mark jump threshold",
    )?;
    for bar in bars {
        bar.validate()?;
        ensure(
            bar.close_price.is_some()
                && bar.range_sq.is_some()
                && bar.trades.is_some()
                && bar.taker_buy_volume.is_some(),
            "count/mark requires complete close/range/trades/buy fields",
        )?;
    }
    ensure(
        bars.windows(2)
            .all(|p| p[1].envelope.ts_event_ns - p[0].envelope.ts_event_ns == 1_000_000_000),
        "count/mark requires contiguous one-second bars",
    )?;
    let n = bars.len();
    let logs: Vec<_> = bars.iter().map(|b| b.open_price.ln()).collect();
    let closes: Vec<_> = bars.iter().map(|b| b.close_price.unwrap().ln()).collect();
    let ret: Vec<_> = logs.windows(2).map(|p| p[1] - p[0]).collect();
    let active: Vec<_> = ret.iter().map(|r| f64::from(*r != 0.)).collect();
    let past = |w: usize, lag: usize| &ret[ret.len() - lag - w..ret.len() - lag];
    let rate = |w: usize, lag: usize| {
        total(
            active[active.len() - lag - w..active.len() - lag]
                .iter()
                .copied(),
        ) / w as f64
    };
    let ms = |w: usize, lag: usize| {
        let r = past(w, lag);
        total(r.iter().map(|r| r * r)) / r.iter().filter(|r| **r != 0.).count().max(1) as f64
    };
    let mut c = BTreeMap::new();
    c.insert("remaining_s".to_string(), 30.);
    c.insert("past_same_h".into(), rate(30, 0));
    for w in [5, 10, 15, 30, 60, 120, 300, 900, 1800, 3600] {
        c.insert(format!("past_rate_{w}"), rate(w, 0));
    }
    for (a, b) in [(5, 30), (15, 60), (30, 120), (60, 300), (300, 900)] {
        c.insert(format!("past_rate_diff_{a}_{b}"), rate(a, 0) - rate(b, 0));
    }
    for (flag, name) in [(false, "unchanged_streak"), (true, "changed_streak")] {
        c.insert(
            name.into(),
            (ret.iter()
                .rev()
                .take_while(|r| (**r != 0.) == flag)
                .count()
                .min(3600) as f64)
                .ln_1p(),
        );
    }
    for w in [30, 60, 300] {
        let a = &active[active.len() - w..];
        let pairs = total(a.windows(2).map(|p| p[0] * p[1])) / (w - 1) as f64;
        c.insert(
            format!("change_pair_excess_{w}"),
            pairs - rate(w - 1, 1) * rate(w - 1, 0),
        );
    }
    let volume: Vec<_> = bars.iter().map(|b| b.volume).collect();
    let trades: Vec<_> = bars.iter().map(|b| b.trades.unwrap() as f64).collect();
    let buy: Vec<_> = bars.iter().map(|b| b.taker_buy_volume.unwrap()).collect();
    let tail = |w: usize| n - w;
    for w in [5, 15, 60, 300, 900] {
        let v = total(volume[tail(w)..].iter().copied());
        c.insert(
            format!("trade_intensity_{w}"),
            (total(trades[tail(w)..].iter().copied()) / w as f64).ln_1p(),
        );
        c.insert(format!("log_volume_per_s_{w}"), (v / w as f64).ln_1p());
        c.insert(
            format!("close_change_rate_{w}"),
            closes[n - w - 1..]
                .windows(2)
                .filter(|p| p[0] != p[1])
                .count() as f64
                / w as f64,
        );
        c.insert(
            format!("taker_buy_share_{w}"),
            if v > 0. {
                (total(buy[tail(w)..].iter().copied()) / v).clamp(0., 1.)
            } else {
                0.5
            },
        );
    }
    let trade60 = mean(&trades[tail(60)..]);
    let log_trades: Vec<_> = trades.iter().map(|v| v.ln_1p()).collect();
    let net: Vec<_> = buy
        .iter()
        .zip(&volume)
        .map(|(b, v)| (2. * b - v).clamp(-v, *v))
        .collect();
    let fractions: Vec<_> = net
        .iter()
        .zip(&volume)
        .map(|(v, t)| ratio(*v, *t))
        .collect();
    let tape = [
        ("trade_count_log_30", mean(&trades[tail(30)..]).ln_1p()),
        (
            "trade_count_relative_30_900",
            mean(&trades[tail(30)..]).ln_1p() - mean(&trades[n - 930..n - 30]).ln_1p(),
        ),
        (
            "trade_size_log_60",
            ratio(mean(&volume[tail(60)..]), trade60).ln_1p(),
        ),
        (
            "trade_empty_fraction_60",
            1. - trades[tail(60)..].iter().filter(|v| **v > 0.).count() as f64 / 60.,
        ),
        (
            "trade_idle_age_log",
            (trades
                .iter()
                .rev()
                .take_while(|v| **v == 0.)
                .count()
                .min(3600) as f64)
                .ln_1p(),
        ),
        (
            "trade_count_concentration_60",
            ratio(
                total(trades[tail(60)..].iter().map(|v| v * v)) / 60.,
                trade60 * trade60,
            )
            .max(1.)
            .ln(),
        ),
        (
            "trade_count_autocorr_60",
            correlation(&log_trades[n - 60..], &log_trades[n - 61..n - 1]),
        ),
        (
            "flow_imbalance_30",
            ratio(
                total(net[tail(30)..].iter().copied()),
                total(volume[tail(30)..].iter().copied()),
            ),
        ),
        (
            "flow_strength_30",
            ratio(
                total(net[tail(30)..].iter().map(|v| v.abs())),
                total(volume[tail(30)..].iter().copied()),
            ),
        ),
        (
            "flow_coherence_60",
            ratio(
                total(net[tail(60)..].iter().copied()).abs(),
                total(net[tail(60)..].iter().map(|v| v.abs())),
            ),
        ),
        (
            "flow_autocorr_60",
            correlation(&fractions[n - 60..], &fractions[n - 61..n - 1]),
        ),
    ];
    for (name, value) in tape {
        c.insert(name.into(), f64::from(value as f32));
    }
    let decision = bars[n - 1].envelope.ts_event_ns / 1_000_000_000 + 1;
    let phase = decision.rem_euclid(86400) as f64 * (2. * std::f64::consts::PI / 86400.);
    for (name, value) in [
        ("clock_utc_day_sin", phase.sin()),
        ("clock_utc_day_cos", phase.cos()),
        (
            "clock_utc_weekend",
            f64::from((decision.div_euclid(86400) + 3).rem_euclid(7) >= 5),
        ),
    ] {
        c.insert(name.into(), f64::from(value as f32));
    }
    let mut m = BTreeMap::new();
    for w in [10, 30, 60, 120, 180, 240, 300, 900, 1800, 3600] {
        m.insert(format!("nonzero_ms_{w}"), ms(w, 0));
    }
    for w in [10, 60, 900, 1800, 3600] {
        m.insert(format!("nonzero_rate_{w}"), rate(w, 0));
    }
    for (a, b) in [
        (10, 60),
        (30, 120),
        (60, 300),
        (120, 300),
        (180, 300),
        (240, 300),
        (300, 900),
        (300, 3600),
        (60, 3600),
    ] {
        m.insert(
            format!("log_nonzero_ms_ratio_{a}_{b}"),
            ((ms(a, 0) + EPS) / (ms(b, 0) + EPS)).ln(),
        );
    }
    for (w, lag) in [
        (60, 30),
        (60, 60),
        (120, 30),
        (120, 60),
        (300, 60),
        (300, 120),
    ] {
        m.insert(
            format!("dlog_nonzero_ms_{w}_lag{lag}"),
            (ms(w, 0) + EPS).ln() - (ms(w, lag) + EPS).ln(),
        );
    }
    for w in [60, 120, 300] {
        let r = past(w, 0);
        let sq = total(r.iter().map(|r| r * r));
        let change = logs[n - 1] - logs[n - 1 - w];
        for (prefix, value) in [
            ("ret", change),
            ("abs_ret", change.abs()),
            ("trend_z", change / (sq + EPS).sqrt()),
            (
                "eff",
                change.abs() / (total(r.iter().map(|r| r.abs())) + EPS),
            ),
            ("chop", ((sq + EPS) / (change * change + EPS)).ln()),
            (
                "jump_count",
                r.iter().filter(|r| r.abs() > jump).count() as f64,
            ),
            (
                "jump_share",
                total(r.iter().filter(|r| r.abs() > jump).map(|r| r * r)) / (sq + EPS),
            ),
            (
                "zmax",
                r.iter().map(|r| r.abs()).fold(0., f64::max) / (sq / w as f64 + EPS).sqrt(),
            ),
        ] {
            m.insert(format!("{prefix}_{w}"), value);
        }
    }
    for w in [60, 300, 900] {
        m.insert(
            format!("log_volume_{w}"),
            (total(volume[tail(w)..].iter().copied()) + EPS).ln(),
        );
    }
    for (a, b) in [(60, 300), (300, 900)] {
        m.insert(
            format!("volume_ratio_{a}_{b}"),
            ((total(volume[tail(a)..].iter().copied()) + EPS)
                / (total(volume[tail(b)..].iter().copied()) + EPS))
                .ln(),
        );
    }
    let mut moves: Vec<_> = past(60, 0)
        .iter()
        .filter(|r| **r != 0.)
        .map(|r| r.abs())
        .collect();
    moves.sort_by(f64::total_cmp);
    let median = if moves.is_empty() {
        0.
    } else {
        (moves[(moves.len() - 1) / 2] + moves[moves.len() / 2]) / 2.
    };
    m.insert("median_nonzero_move".into(), f64::from(median as f32));
    let volume_clock = ratio(
        total(
            volume[tail(300)..]
                .iter()
                .zip(&log_trades[tail(300)..])
                .map(|(v, l)| v * l),
        ),
        total(volume[tail(300)..].iter().copied()),
    );
    let trade_clock = ratio(
        total(
            trades[tail(300)..]
                .iter()
                .zip(&log_trades[tail(300)..])
                .map(|(v, l)| v * l),
        ),
        total(trades[tail(300)..].iter().copied()),
    );
    m.insert(
        "spot_count_size_association_300".into(),
        f64::from((volume_clock - trade_clock) as f32),
    );
    let ranges = total(bars[tail(60)..].iter().map(|b| b.range_sq.unwrap())) / 60.;
    let gap = total((n - 60..n).map(|i| (logs[i] - closes[i - 1]).powi(2))) / 60.;
    m.insert(
        "bar_intrasecond_share_60".into(),
        f64::from(ratio(ranges, ranges + gap) as f32),
    );
    let count_before_cast = COUNT_FEATURES.map(|name| c[name]);
    let mark_before_cast = MARK_FEATURES.map(|name| m[name]);
    let count = count_before_cast.map(|value| value as f32);
    let mark = mark_before_cast.map(|value| value as f32);
    ensure(
        count.iter().chain(&mark).all(|v| v.is_finite()),
        "nonfinite count/mark features",
    )?;
    Ok(Features {
        count,
        mark,
        rates: NODES.map(|h| rate(h, 0) as f32),
        rates_before_cast: NODES.map(|h| rate(h, 0)),
        count_before_cast,
        mark_before_cast,
    })
}

#[derive(Default)]
pub(crate) struct Cache {
    key: Option<(u64, u64, i64)>,
    features: Option<Features>,
}
pub(crate) type SharedCache = Arc<Mutex<Cache>>;

pub(crate) fn build(def: &FactorDefinition, cache: SharedCache) -> Result<Box<dyn Factor>> {
    def.validate()?;
    crate::rv::parameters(def, &["column", "horizon", "jump_threshold"])?;
    let column = def.parameters["column"];
    let h = crate::rv::integer(def, "horizon")?;
    ensure(
        column >= 0. && column.fract() == 0. && column < 118. && NODES.contains(&h),
        "invalid count/mark column or horizon",
    )?;
    ensure(
        def.inputs.len() == 1
            && def.inputs[0].key.kind == InputKind::Bar
            && def.inputs[0].key.period_ns == Some(1_000_000_000)
            && def.inputs[0].window == Window::Rows(3601)
            && def.inputs[0].sampling.is_none(),
        "count/mark requires exact 3601 raw bars",
    )?;
    Ok(Box::new(Column {
        input: def.inputs[0].clone(),
        column: column as usize,
        h,
        jump: def.parameters["jump_threshold"],
        cache,
    }))
}

struct Column {
    input: InputRequirement,
    column: usize,
    h: usize,
    jump: f64,
    cache: SharedCache,
}
impl Factor for Column {
    fn consumes_inputs(&self) -> bool {
        false
    }
    fn compute(&mut self, view: DataView<'_>) -> Result<Option<f64>> {
        let Some((epoch, revision)) = view.input_identity(&self.input.key) else {
            return Ok(None);
        };
        let Some(latest) = view.latest(&self.input.key) else {
            return Ok(None);
        };
        let key = (epoch, revision, latest.source_time_ns);
        let mut cache = self
            .cache
            .lock()
            .map_err(|_| Error("count/mark cache poisoned".into()))?;
        if cache.key != Some(key) {
            cache.key = Some(key);
            cache.features = None;
            let window = view.window(&self.input);
            if !window.complete {
                return Ok(None);
            }
            let bars: Vec<_> = window
                .records
                .iter()
                .filter_map(|r| {
                    if let CanonicalEvent::Bar(b) = &r.event {
                        Some(b)
                    } else {
                        None
                    }
                })
                .collect();
            cache.features = Some(compute(&bars, self.jump)?);
        }
        Ok(cache.features.as_ref().map(|v| {
            f64::from(v.column(
                NODES.iter().position(|h| *h == self.h).unwrap(),
                self.column,
            ))
        }))
    }
    fn reset(&mut self) {
        if let Ok(mut c) = self.cache.lock() {
            *c = Cache::default();
        }
    }
}

pub const COUNT_FEATURES: [&str; 56] = [
    "remaining_s",
    "past_same_h",
    "past_rate_5",
    "past_rate_10",
    "past_rate_15",
    "past_rate_30",
    "past_rate_60",
    "past_rate_120",
    "past_rate_300",
    "past_rate_900",
    "past_rate_1800",
    "past_rate_3600",
    "past_rate_diff_5_30",
    "past_rate_diff_15_60",
    "past_rate_diff_30_120",
    "past_rate_diff_60_300",
    "past_rate_diff_300_900",
    "unchanged_streak",
    "changed_streak",
    "change_pair_excess_30",
    "change_pair_excess_60",
    "change_pair_excess_300",
    "trade_intensity_5",
    "log_volume_per_s_5",
    "close_change_rate_5",
    "taker_buy_share_5",
    "trade_intensity_15",
    "log_volume_per_s_15",
    "close_change_rate_15",
    "taker_buy_share_15",
    "trade_intensity_60",
    "log_volume_per_s_60",
    "close_change_rate_60",
    "taker_buy_share_60",
    "trade_intensity_300",
    "log_volume_per_s_300",
    "close_change_rate_300",
    "taker_buy_share_300",
    "trade_intensity_900",
    "log_volume_per_s_900",
    "close_change_rate_900",
    "taker_buy_share_900",
    "trade_count_log_30",
    "trade_count_relative_30_900",
    "trade_size_log_60",
    "trade_empty_fraction_60",
    "trade_idle_age_log",
    "trade_count_concentration_60",
    "trade_count_autocorr_60",
    "flow_imbalance_30",
    "flow_strength_30",
    "flow_coherence_60",
    "flow_autocorr_60",
    "clock_utc_day_sin",
    "clock_utc_day_cos",
    "clock_utc_weekend",
];

pub const MARK_FEATURES: [&str; 62] = [
    "nonzero_ms_10",
    "nonzero_rate_10",
    "nonzero_ms_30",
    "nonzero_ms_60",
    "nonzero_rate_60",
    "nonzero_ms_120",
    "nonzero_ms_180",
    "nonzero_ms_240",
    "nonzero_ms_300",
    "nonzero_ms_900",
    "nonzero_rate_900",
    "nonzero_ms_1800",
    "nonzero_rate_1800",
    "nonzero_ms_3600",
    "nonzero_rate_3600",
    "log_nonzero_ms_ratio_10_60",
    "log_nonzero_ms_ratio_30_120",
    "log_nonzero_ms_ratio_60_300",
    "log_nonzero_ms_ratio_120_300",
    "log_nonzero_ms_ratio_180_300",
    "log_nonzero_ms_ratio_240_300",
    "log_nonzero_ms_ratio_300_900",
    "log_nonzero_ms_ratio_300_3600",
    "log_nonzero_ms_ratio_60_3600",
    "dlog_nonzero_ms_60_lag30",
    "dlog_nonzero_ms_60_lag60",
    "dlog_nonzero_ms_120_lag30",
    "dlog_nonzero_ms_120_lag60",
    "dlog_nonzero_ms_300_lag60",
    "dlog_nonzero_ms_300_lag120",
    "ret_60",
    "abs_ret_60",
    "trend_z_60",
    "eff_60",
    "chop_60",
    "ret_120",
    "abs_ret_120",
    "trend_z_120",
    "eff_120",
    "chop_120",
    "ret_300",
    "abs_ret_300",
    "trend_z_300",
    "eff_300",
    "chop_300",
    "jump_count_60",
    "jump_share_60",
    "zmax_60",
    "jump_count_120",
    "jump_share_120",
    "zmax_120",
    "jump_count_300",
    "jump_share_300",
    "zmax_300",
    "log_volume_60",
    "log_volume_300",
    "log_volume_900",
    "volume_ratio_60_300",
    "volume_ratio_300_900",
    "median_nonzero_move",
    "spot_count_size_association_300",
    "bar_intrasecond_share_60",
];
