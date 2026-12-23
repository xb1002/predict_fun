use anyhow::{Result, ensure};

use pm_nautilus::{
    mapping::InstrumentMap,
    market_quotes::BookQuotePolicy,
    snapshot::{SnapshotAssembler, SnapshotConfig},
};

#[derive(Clone, Debug)]
pub struct PricingAssembly {
    snapshot: SnapshotConfig,
    policy: BookQuotePolicy,
    depth_half_life_ms: u64,
}
impl PricingAssembly {
    pub fn for_runtime(config: &crate::config::RuntimeConfig) -> Self {
        Self {
            snapshot: config.snapshot_config(),
            depth_half_life_ms: config
                .pricing_adjustments
                .spot()
                .map_or(0, |s| s.depth_half_life_ms),
            policy: if config.strategy_name == pm_strategies::TAIL_V2 {
                BookQuotePolicy::PredictOneSided
            } else {
                BookQuotePolicy::default()
            },
        }
    }
    pub fn snapshot_config(&self) -> &SnapshotConfig {
        &self.snapshot
    }
    pub fn settlement_samples(&self) -> usize {
        1
    }
    pub fn assembler(&self, market: InstrumentMap) -> Result<SnapshotAssembler> {
        let mut snapshots =
            SnapshotAssembler::with_book_policy(market, self.snapshot.clone(), self.policy)?;
        snapshots.enable_depth_filter(self.depth_half_life_ms);
        Ok(snapshots)
    }
    pub fn validate_requirements(
        &self,
        requirements: &pm_market_data::DataRequirements,
    ) -> Result<()> {
        use pm_market_data::{DataPurpose as P, DataRole as R};
        ensure!(
            requirements
                .subscriptions
                .iter()
                .any(|r| r.role == R::BinanceBbo && r.purpose == P::Pricing),
            "missing pricing BBO requirement"
        );
        Ok(())
    }
}
