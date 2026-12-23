use super::{Input, SpotObi};
use std::collections::VecDeque;

const RESET_NS: i64 = 1_000_000_000;

fn weight(age: i64) -> f64 {
    ((RESET_NS - age) as f64 / (RESET_NS - super::FRESH_NS) as f64).clamp(0., 1.)
}

/// 买卖量先按持续时间积分。收到新盘口时只结算上一档，不能按事件数加权。
#[derive(Clone, Debug)]
pub struct DepthFilter {
    start: i64,
    rate: f64,
    last: Option<Depth>,
}

#[derive(Clone, Debug)]
struct Depth {
    at: i64,
    qty: f64,
    signed: f64,
    avg_qty: f64,
    avg_signed: f64,
}

impl DepthFilter {
    pub fn new(start_ns: i64, half_life_ms: u64) -> Self {
        Self {
            start: start_ns,
            rate: std::f64::consts::LN_2 / half_life_ms as f64,
            last: None,
        }
    }

    fn average(&self, at: i64) -> Option<(f64, f64)> {
        let p = self.last.as_ref()?;
        let elapsed = at.checked_sub(p.at)?;
        if !(0..RESET_NS).contains(&elapsed) {
            return None;
        }
        let w = (-(elapsed as f64 * 1e-6) * self.rate).exp();
        Some((
            p.qty + (p.avg_qty - p.qty) * w,
            p.signed + (p.avg_signed - p.signed) * w,
        ))
    }

    pub fn observe(&mut self, at: i64, obi: Option<f32>, qty: Option<f64>) {
        let Some((i, qty)) = obi
            .zip(qty)
            .filter(|(i, q)| (-1.0..=1.0).contains(i) && q.is_finite() && *q > 0.)
        else {
            self.last = None;
            return;
        };
        let signed = f64::from(i) * qty;
        let (avg_qty, avg_signed) = self
            .last
            .as_ref()
            .filter(|v| v.at >= self.start)
            .and_then(|_| self.average(at))
            .unwrap_or((qty, signed));
        self.last = Some(Depth {
            at,
            qty,
            signed,
            avg_qty,
            avg_signed,
        });
    }

    pub fn value(&self, at: i64) -> Option<f64> {
        let (qty, signed) = self.average(at)?;
        (qty > 0.).then(|| (signed / qty).clamp(-1., 1.))
    }
}

/// 同一毫秒只保留最后的现货和变动状态。λ 按时间而非 tick 数计算。
#[derive(Clone, Default)]
struct Activity {
    prices: VecDeque<(i64, f64)>,
    intervals: VecDeque<(i64, f64, f64)>,
    previous: Option<(i64, Option<bool>)>,
    duration: f64,
    moved: f64,
}

impl Activity {
    fn update(&mut self, ms: i64, spot: f64) -> f64 {
        if let Some((t, Some(moved))) = self.previous {
            let dt = (ms - t).min(1000) as f64 * 0.001;
            if dt > 0. {
                // 取窗口起点之前的累计时间，保持与研究版逐毫秒积分的运算顺序一致。
                self.intervals.push_back((t, self.duration, self.moved));
                self.duration += dt;
                if moved {
                    self.moved += dt;
                }
            }
        }
        while self.intervals.front().is_some_and(|r| r.0 < ms - 30000) {
            self.intervals.pop_front();
        }
        while self.prices.get(1).is_some_and(|r| r.0 <= ms - 1000) {
            self.prices.pop_front();
        }
        let moved = self
            .prices
            .front()
            .filter(|r| (1000..=1250).contains(&(ms - r.0)))
            .map(|r| (spot - r.1).abs() > 0.0100001);
        self.previous = Some((ms, moved));
        if self.prices.back().is_some_and(|p| p.0 == ms) {
            self.prices.pop_back();
        }
        self.prices.push_back((ms, spot));
        let (_, duration, moved) =
            self.intervals
                .front()
                .copied()
                .unwrap_or((ms, self.duration, self.moved));
        (1. + self.moved - moved) / (2. + self.duration - duration)
    }
}

#[derive(Clone, Default)]
pub(super) struct Direction {
    activity: Activity,
    previous: Option<(i64, f64)>,
}

impl Direction {
    pub(super) fn update(&mut self, s: &Input, cfg: SpotObi) -> Option<f64> {
        let lambda = self.activity.update(s.ms(), s.spot);
        let Some(raw) = s.obi.filter(|_| s.spot_age_ns < RESET_NS) else {
            self.previous = None;
            return None;
        };
        let obi = if cfg.depth_half_life_ms > 0 {
            let Some(i) = s.smoothed_obi else {
                self.previous = None;
                return None;
            };
            i
        } else {
            raw
        };
        let p = s.base;
        let side = p.min(1. - p);
        let mass = if p == 0.5 { 0.5 * (1. - s.p0) } else { side };
        let time = s.horizon.min(1.);
        let decay = time / (1. + lambda * s.horizon).sqrt();
        let amplitude = cfg.coefficient * mass;
        let delta = if cfg.depth_half_life_ms == 0 {
            amplitude * (obi * decay)
        } else {
            amplitude * decay * obi
        };
        let w = weight(s.spot_age_ns);
        if cfg.tolerance_cents == 0. {
            return Some(delta * w);
        }
        let target = (p + delta) - p;
        // 与冻结的 0.5¢ 容差版一致，原始 OBI 为零时使用剩余单侧概率上界。
        let limit = if raw.abs() > 1e-8 {
            ((p + amplitude * (raw * decay) - p) / raw).abs()
        } else {
            cfg.coefficient * side * time
        };
        let b = cfg.tolerance_cents * 0.01;
        let source = s.at.saturating_sub(s.spot_age_ns);
        let applied = match self.previous {
            // 过期时只减弱最后有效修正，不让容差把它重新推回目标。
            Some((at, v)) if at == source && s.spot_age_ns > super::FRESH_NS => {
                return Some(v.clamp(-limit, limit) * w);
            }
            Some((at, v)) if s.at.saturating_sub(at) < RESET_NS => {
                (v * weight(s.at.saturating_sub(at))).clamp(target - b, target + b)
            }
            _ => target,
        }
        .clamp(-limit, limit);
        self.previous = Some((source, applied));
        Some(applied * w)
    }
}
