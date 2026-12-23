//! 引用表只在启动时读取。市场建立时复制空状态，表数据用 Arc 共享。
use crate::config::RuntimeConfig;
use anyhow::{Context, Result, bail, ensure};
use pm_contracts::MarketSnapshot;
use pm_models::{
    PricingArtifact, PricingEngine, activity_fhs::ActivityFhsArtifact, engine::PricingFrame,
};
use pm_pricing::{
    adjustments::{Adjustments, Input},
    pricing_input::PricingPriceStream,
};
use serde::Deserialize;
use std::{path::Path, sync::Arc};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Reference {
    shape_version: String,
    rv_version: String,
    cut_utc: chrono::NaiveDate,
    last_end_utc: chrono::DateTime<chrono::Utc>,
    s0_by_remaining_second: Vec<Option<f64>>,
}

impl Reference {
    fn load(path: &Path, artifact: &ActivityFhsArtifact) -> Result<Self> {
        let r: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        let m = &artifact.manifest;
        ensure!(
            r.shape_version == m.model_version && r.rv_version == m.shape_rv_version,
            "dynamicWidth model version mismatch"
        );
        let cut = r.cut_utc.and_hms_opt(0, 0, 0).unwrap().and_utc();
        ensure!(
            cut.timestamp_nanos_opt() == Some(m.calibration.window_end_ns) && r.last_end_utc < cut,
            "dynamicWidth reference cutoff mismatch"
        );
        ensure!(
            r.s0_by_remaining_second.len() == 300
                && r.s0_by_remaining_second
                    .iter()
                    .flatten()
                    .all(|v| (0.0..=0.25).contains(v)),
            "invalid dynamicWidth reference"
        );
        Ok(r)
    }
}

#[derive(Clone)]
pub(crate) struct MarketAdjustments {
    pub id: Arc<str>,
    pub reference_hash: Option<Arc<str>>,
    state: Adjustments,
}

impl MarketAdjustments {
    pub fn load(config: &RuntimeConfig, engine: &PricingEngine) -> Result<Option<Self>> {
        let cfg = &config.pricing_adjustments;
        if cfg.disabled() {
            return Ok(None);
        }
        let PricingArtifact::Activity(shape) = &engine.pricing_artifact else {
            bail!("pricingAdjustments requires Activity-FHS")
        };
        let (reference, reference_hash) = if let Some(w) = cfg.width() {
            let r = Reference::load(&w.reference, shape)
                .with_context(|| format!("加载动态宽度参考表 {}", w.reference.display()))?;
            let hash = pm_models::sha256(&serde_json::to_vec(&r.s0_by_remaining_second)?);
            (
                Some(Arc::new(r.s0_by_remaining_second.try_into().unwrap())),
                Some(Arc::<str>::from(hash)),
            )
        } else {
            (None, None)
        };
        // 组合标识不依赖本机文件路径。
        let key = serde_json::to_vec(&(
            shape.calibration,
            cfg.spot(),
            cfg.bias(),
            reference_hash.as_deref(),
        ))?;
        let id = format!("adj-v2-{}", &pm_models::sha256(&key)[..16]).into();
        Ok(Some(Self {
            id,
            reference_hash,
            state: Adjustments::new(cfg, reference)?,
        }))
    }

    pub fn apply(
        &mut self,
        artifact: &PricingArtifact,
        frame: &mut PricingFrame,
        s: &MarketSnapshot,
        stream: &PricingPriceStream,
        market_trigger: bool,
    ) -> Result<()> {
        let (PricingArtifact::Activity(shape), Some(nominal)) = (artifact, &frame.nominal) else {
            bail!("missing Activity-FHS frame")
        };
        let price = &mut frame.result;
        let mid = (s.yes_bid > 0. && s.yes_bid < s.yes_ask && s.yes_ask < 1.)
            .then_some((s.yes_bid + s.yes_ask) * 0.5);
        let obi = s
            .spot_obi
            .filter(|i| (-1.0..=1.0).contains(i))
            .map(f64::from);
        let x = Input {
            at: s.timestamp_ns,
            spot: s.spot,
            horizon: s.horizon_seconds(),
            base: price.up_probability,
            p0: nominal.p0,
            spot_age_ns: s.spot_age_ns,
            book_age_ns: s.book_age_ns,
            obi,
            smoothed_obi: stream.smoothed_obi(s.timestamp_ns),
            mid,
            rv_at: price.rv_timestamp_ns,
            rv_mean: price.rv_mean,
        };
        let reprice = |a| shape.probability_at_scale(nominal, s.spot, s.strike, a);
        let delta = if market_trigger {
            self.state.update(&x, reprice)?
        } else {
            self.state.preview(&x, reprice)?
        };
        price.base_up_probability = Some(x.base);
        price.up_probability = delta.fair;
        price.down_probability = 1. - delta.fair;
        price.model_version.push('+');
        price.model_version.push_str(&self.id);
        if let Some(diag) = &mut price.pricing_diagnostics {
            diag["adjustments"] = serde_json::to_value(delta)?;
        }
        Ok(())
    }
}
