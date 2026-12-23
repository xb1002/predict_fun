use crate::config::RuntimeConfig;
pub use crate::venue::predict::run;
use anyhow::Result;
pub struct RuntimeInputs {
    pub data: pm_market_data::LiveConfig,
    pub pricing: pm_models::PricingEngine,
    pub sources: crate::pricing_sources::PricingAssembly,
    pub(crate) adjustments: Option<crate::adjustments::MarketAdjustments>,
}

impl RuntimeInputs {
    pub fn load(config: &RuntimeConfig) -> Result<Self> {
        let data = config.data()?;
        let (pricing, sources) = crate::models::load_with_sources(config)?;
        sources.validate_requirements(&data.data_requirements())?;
        let adjustments = crate::adjustments::MarketAdjustments::load(config, &pricing)?;
        Ok(Self {
            adjustments,
            data,
            pricing,
            sources,
        })
    }
}
