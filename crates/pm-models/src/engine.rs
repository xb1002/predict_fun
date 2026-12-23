use crate::{NS_PER_SECOND, Result, data::Bar, har_fhs::HarFhsArtifact, rv::FastRvRuntime};
use pm_contracts::{MarketSnapshot, Pricer, PricingResult};

pub enum PricingArtifact {
    Har(HarFhsArtifact),
    /// 活动条件终点形状，需要与 RV 同帧的活动上下文。
    Activity(Box<crate::activity_fhs::ActivityFhsArtifact>),
}

impl PricingArtifact {
    pub fn model_version(&self) -> &str {
        match self {
            Self::Har(a) => &a.metadata.model_version,
            Self::Activity(a) => &a.manifest.model_version,
        }
    }
}

pub struct PricingEngine {
    pub rv_runtime: FastRvRuntime,
    pub pricing_artifact: PricingArtifact,
}

pub(crate) fn deterministic(value: f64, strike: f64) -> f64 {
    if value == strike {
        0.5
    } else if value >= strike {
        1.0
    } else {
        0.0
    }
}

impl PricingEngine {
    pub fn new(rv_runtime: FastRvRuntime, pricing_artifact: PricingArtifact) -> Self {
        Self {
            rv_runtime,
            pricing_artifact,
        }
    }
    pub fn ready(&self) -> bool {
        self.rv_runtime.ready()
    }
    pub fn latest_bar_timestamp_ns(&self) -> Option<i64> {
        self.rv_runtime.latest_timestamp_ns()
    }
    pub fn required_history_rows(&self) -> usize {
        self.rv_runtime.metadata().required_history_rows
    }
    pub fn update_bar(&mut self, bar: Bar) -> Result<()> {
        self.rv_runtime.update_bar(bar)
    }
    pub fn update_prediction(&mut self, horizon: f64) -> Result<bool> {
        self.rv_runtime.update_prediction(horizon)
    }
    pub fn supports_horizon(&self, horizon: f64) -> bool {
        match &self.pricing_artifact {
            PricingArtifact::Har(artifact) => {
                horizon >= artifact.metadata.min_horizon_seconds as f64
                    && horizon
                        <= artifact
                            .metadata
                            .max_horizon_seconds
                            .min(*self.rv_runtime.metadata().horizons.last().unwrap())
                            as f64
            }
            PricingArtifact::Activity(_) => {
                horizon > 0.0
                    && horizon <= 300.0
                    && horizon <= *self.rv_runtime.metadata().horizons.last().unwrap() as f64
            }
        }
    }
    pub fn can_price(&self, timestamp: i64, horizon: Option<f64>) -> bool {
        horizon.is_none_or(|h| self.supports_horizon(h)) && self.rv_runtime.can_predict(timestamp)
    }
    pub fn can_price_snapshot(&self, snapshot: &MarketSnapshot) -> bool {
        if !self.can_price(snapshot.timestamp_ns, Some(snapshot.horizon_seconds()))
            || !snapshot.spot.is_finite()
            || !snapshot.strike.is_finite()
        {
            return false;
        }
        match &self.pricing_artifact {
            PricingArtifact::Activity(_) => self
                .rv_runtime
                .activity_context(snapshot.timestamp_ns)
                .is_some(),
            _ => true,
        }
    }
    pub fn prediction_horizon_seconds(&self, snapshot: &MarketSnapshot) -> f64 {
        snapshot.horizon_seconds()
    }
    pub fn prediction_horizon_for_market(&self, start: i64, expiry: i64, timestamp: i64) -> f64 {
        let _ = start;
        (i128::from(expiry) - i128::from(timestamp)) as f64 / NS_PER_SECOND as f64
    }
}

/// 同一次推断的名义分布和对外结果，避免从诊断 JSON 或上一场读取形状。
pub struct PricingFrame {
    pub result: PricingResult,
    pub nominal: Option<crate::activity_fhs::ActivityFhsPrice>,
}

impl Pricer for PricingEngine {
    type Error = crate::ModelError;
    fn price(&mut self, s: &MarketSnapshot) -> Result<PricingResult> {
        Ok(self.price_frame(s)?.result)
    }
}

impl PricingEngine {
    pub fn price_frame(&mut self, s: &MarketSnapshot) -> Result<PricingFrame> {
        let mut nominal = None;
        let rv = self
            .rv_runtime
            .predict(s.timestamp_ns, self.prediction_horizon_seconds(s))?;
        let mut pricing_diagnostics = None;
        let (fair, raw, z, raw_z, total, raw_total) = match &mut self.pricing_artifact {
            PricingArtifact::Activity(a) => {
                let context = self
                    .rv_runtime
                    .activity_context(s.timestamp_ns)
                    .ok_or_else(|| {
                        crate::ModelError::Invalid(
                            "activity FHS has no valid same-frame activity".into(),
                        )
                    })?;
                let p = a.price(
                    s.spot,
                    s.strike,
                    s.horizon_seconds(),
                    rv.rv_mean,
                    context.changes_60,
                )?;
                let raw = a.price(
                    s.spot,
                    s.strike,
                    s.horizon_seconds(),
                    rv.raw_rv_mean,
                    context.changes_60,
                )?;
                a.last_price = Some(p);
                nominal = Some(p);
                pricing_diagnostics = Some(serde_json::json!({
                    "activity": context, "nominal": p, "raw": raw,
                    "shape_rv_version": a.manifest.shape_rv_version,
                    "shape_version": a.manifest.model_version,
                    "sources": a.manifest.sources,
                }));
                (
                    p.up_probability,
                    raw.up_probability,
                    p.z_threshold,
                    raw.z_threshold,
                    rv.rv_mean * s.horizon_seconds(),
                    rv.raw_rv_mean * s.horizon_seconds(),
                )
            }
            PricingArtifact::Har(a) => {
                let p = a
                    .model
                    .price_one(s.spot, s.strike, s.horizon_seconds(), rv.rv_mean)?;
                let raw =
                    a.model
                        .price_one(s.spot, s.strike, s.horizon_seconds(), rv.raw_rv_mean)?;
                (
                    p.up_probability,
                    raw.up_probability,
                    p.z_threshold,
                    raw.z_threshold,
                    rv.rv_mean * s.horizon_seconds(),
                    rv.raw_rv_mean * s.horizon_seconds(),
                )
            }
        };
        let result = PricingResult {
            timestamp_ns: s.timestamp_ns,
            market_id: s.market_id.clone(),
            up_probability: fair,
            down_probability: 1.0 - fair,
            base_up_probability: None,
            raw_up_probability: raw,
            raw_down_probability: 1.0 - raw,
            rv_mean: rv.rv_mean,
            raw_rv_mean: rv.raw_rv_mean,
            z_threshold: z,
            raw_z_threshold: raw_z,
            model_version: format!(
                "{}+{}",
                self.pricing_artifact.model_version(),
                self.rv_runtime.metadata().model_version
            ),
            predicted_total_rv: total,
            raw_predicted_total_rv: raw_total,
            rv_floor_applied: rv.rv_mean > rv.raw_rv_mean,
            rv_timestamp_ns: rv.timestamp_ns,
            rv_lag_ns: s.timestamp_ns - rv.timestamp_ns,
            pricing_diagnostics,
        };
        Ok(PricingFrame { result, nominal })
    }
}
