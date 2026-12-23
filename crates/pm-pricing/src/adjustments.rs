//! V2 同帧报价修正。实例按市场隔离，调用者控制行情时间和可见性。
mod spot;
#[cfg(test)]
mod tests;
mod width;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
pub use spot::DepthFilter;
use std::{path::PathBuf, sync::Arc};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SpotObi {
    pub enabled: bool,
    #[serde(default = "coefficient")]
    pub coefficient: f64,
    #[serde(default = "half_life")]
    pub depth_half_life_ms: u64,
    #[serde(default = "tolerance")]
    pub tolerance_cents: f64,
}
fn coefficient() -> f64 {
    0.70
}
fn half_life() -> u64 {
    20
}
fn tolerance() -> f64 {
    0.5
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketBias {
    pub enabled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DynamicWidth {
    pub enabled: bool,
    #[serde(default)]
    pub reference: PathBuf,
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spot_obi: Option<SpotObi>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_bias: Option<MarketBias>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dynamic_width: Option<DynamicWidth>,
}

impl Config {
    pub fn spot(&self) -> Option<SpotObi> {
        self.spot_obi.filter(|v| v.enabled)
    }
    pub fn width(&self) -> Option<&DynamicWidth> {
        self.dynamic_width.as_ref().filter(|v| v.enabled)
    }
    pub fn bias(&self) -> bool {
        self.market_bias.is_some_and(|v| v.enabled)
    }
    pub fn disabled(&self) -> bool {
        self.spot().is_none() && !self.bias() && self.width().is_none()
    }
    pub fn validate(&self) -> Result<()> {
        if let Some(v) = self.spot() {
            ensure!(
                (0.0..=1.0).contains(&v.coefficient) && (0.0..=100.0).contains(&v.tolerance_cents),
                "invalid spotObi coefficient or toleranceCents"
            );
        }
        if let Some(v) = self.width() {
            ensure!(
                !v.reference.as_os_str().is_empty(),
                "dynamicWidth requires reference"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub struct Input {
    pub at: i64,
    pub horizon: f64,
    pub spot: f64,
    pub spot_age_ns: i64,
    pub book_age_ns: i64,
    pub obi: Option<f64>,
    pub smoothed_obi: Option<f64>,
    pub mid: Option<f64>,
    pub base: f64,
    pub p0: f64,
    pub rv_at: i64,
    pub rv_mean: f64,
}
impl Input {
    fn fresh_mid(&self) -> Option<f64> {
        self.mid.filter(|_| self.book_age_ns <= FRESH_NS)
    }
    fn ms(&self) -> i64 {
        self.at / 1_000_000
    }
}

#[derive(Debug, Serialize, Clone, Copy, PartialEq)]
pub struct Adjustment {
    pub spot_delta: Option<f64>,
    pub obi_missing: bool,
    pub depth_missing: bool,
    pub mid_missing: bool,
    pub market_bias: f64,
    pub width_scale: f64,
    pub width_delta: f64,
    pub before_clip: f64,
    pub fair: f64,
}

const FRESH_NS: i64 = 500_000_000;
const BIAS_RESET_NS: i64 = 5_000_000_000;

#[derive(Default, Clone)]
struct Bias {
    last: Option<(i64, f64)>,
    book_ns: i64,
    value: f64,
    gap: bool,
}

impl Bias {
    fn update(&mut self, s: &Input, u: f64) -> f64 {
        let mid = s.fresh_mid();
        if let Some((t, residual)) = self.last {
            let age = s.at.saturating_sub(self.book_ns);
            if age >= BIAS_RESET_NS {
                *self = Self::default();
            } else if age > FRESH_NS || mid.is_none() || self.gap {
                // 以最后有效盘口的来源时刻为锚，不能每个 tick 重复乘衰减权重。
                let floor = (-4.5_f64).exp();
                let dt = (age - FRESH_NS).max(0) as f64 * 1e-9;
                let decayed = self.value * ((-dt).exp() - floor) / (1. - floor);
                if mid.is_none() {
                    self.gap = true;
                    return decayed;
                }
                // 恢复首帧只接续剩余偏差，不用旧残差补学整个空档。
                self.value = decayed;
            } else {
                let weight = 1. - (-((s.ms() - t) as f64) * 0.001).exp();
                self.value += weight * (residual - self.value).clamp(-0.01, 0.01);
            }
        }
        if let Some(m) = mid {
            self.last = Some((s.ms(), u - m));
            self.book_ns = s.at.saturating_sub(s.book_age_ns);
            self.gap = false;
        }
        self.value
    }
}

/// 每场各自维护的可变状态。参考表在所有场之间共享。
#[derive(Clone)]
pub struct Adjustments {
    spot: Option<(SpotObi, spot::Direction)>,
    bias: Option<Bias>,
    width: Option<(Arc<[Option<f64>; 300]>, width::Width)>,
    last_ns: Option<i64>,
}

impl Adjustments {
    pub fn new(cfg: &Config, reference: Option<Arc<[Option<f64>; 300]>>) -> Result<Self> {
        cfg.validate()?;
        ensure!(
            cfg.width().is_some() == reference.is_some(),
            "inconsistent width reference"
        );
        Ok(Self {
            spot: cfg.spot().map(|c| (c, spot::Direction::default())),
            bias: cfg.bias().then(Bias::default),
            width: reference.map(|v| (v, width::Width::default())),
            last_ns: None,
        })
    }

    /// 复核使用只读试算，不能额外写入历史观测或刷新报价期限。
    pub fn preview(&self, s: &Input, reprice: impl FnOnce(f64) -> f64) -> Result<Adjustment> {
        self.clone().update(s, reprice)
    }

    pub fn update(&mut self, s: &Input, reprice: impl FnOnce(f64) -> f64) -> Result<Adjustment> {
        ensure!(
            self.last_ns.is_none_or(|t| s.at >= t)
                && s.spot_age_ns >= 0
                && s.book_age_ns >= 0
                && s.horizon > 0.
                && s.horizon <= 300.
                && s.spot.is_finite()
                && s.spot > 0.
                && s.rv_mean.is_finite()
                && s.rv_mean >= 0.
                && [s.base, s.p0]
                    .into_iter()
                    .chain(s.mid)
                    .all(|v| (0.0..=1.0).contains(&v))
                && [s.obi, s.smoothed_obi]
                    .into_iter()
                    .flatten()
                    .all(|i| (-1.0..=1.0).contains(&i)),
            "invalid V2 adjustment input"
        );
        self.last_ns = Some(s.at);
        let spot_delta = self
            .spot
            .as_mut()
            .and_then(|(cfg, state)| state.update(s, *cfg));
        let u = s.base + spot_delta.unwrap_or(0.);
        // 偏差只跟踪方向修正后的概率，宽度差值和偏差自身均不反馈。
        let market_bias = self.bias.as_mut().map_or(0., |g| g.update(s, u));
        let width_scale = self.width.as_mut().map_or(1., |(r, w)| w.update(s, r));
        let width_delta = if width_scale == 1. {
            0.
        } else {
            reprice(width_scale) - s.base
        };
        let before_clip = u - market_bias + width_delta;
        ensure!(before_clip.is_finite(), "non-finite adjusted price");
        let fair = before_clip.clamp(u.min(0.001), u.max(0.999));
        Ok(Adjustment {
            spot_delta,
            obi_missing: self.spot.is_some() && s.obi.is_none(),
            depth_missing: self
                .spot
                .as_ref()
                .is_some_and(|(c, _)| c.depth_half_life_ms > 0)
                && s.smoothed_obi.is_none(),
            mid_missing: self.bias.is_some() && s.fresh_mid().is_none(),
            market_bias,
            width_scale,
            width_delta,
            before_clip,
            fair,
        })
    }
}
