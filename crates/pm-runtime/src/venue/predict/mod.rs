pub mod account;
pub mod account_stream;
mod auxiliary;
#[cfg(test)]
#[path = "../../../../pm-strategies/tests/common/mod.rs"]
mod common;
pub mod compaction;
mod economic_recording;
pub mod execution;
pub mod execution_config;
pub mod execution_state;
pub mod fills;
mod http_pool;
mod instruments;
mod inventory;
pub mod maintenance;
pub mod observation;
mod price_to_beat;
#[cfg(test)]
mod pricing_tests;
pub mod protocol;
mod rate_limit;
mod recovery;
pub mod rest;
pub mod rpc;
mod runner;
pub mod session;
pub mod settlement;
pub mod wallet;
pub use price_to_beat::PredictPriceToBeatSource;
pub use runner::run;

pub(crate) fn validate(
    config: &crate::config::RuntimeConfig,
    preparation_probe: bool,
) -> anyhow::Result<()> {
    use anyhow::ensure;
    execution::validate(config)?;
    ensure!(
        !preparation_probe && (!config.execution_available() || config.predict_execution.enabled),
        "Predict execution requires predictExecution.enabled"
    );
    ensure!(config.symbol == "btc", "Predict only verifies BTC 5m");
    ensure!(
        config.snapshot.pricing_horizon_lag_ms == 0,
        "Predict requires unshifted point settlement"
    );

    observation::validate_state(config)
}

pub(crate) fn configure_data(
    config: &crate::config::RuntimeConfig,
    data: &pm_market_data::LiveConfig,
) -> anyhow::Result<()> {
    use anyhow::ensure;
    config.validate_venue(false)?;
    ensure!(
        data.predict_public.as_ref().is_some_and(|p| p.enabled),
        "Predict public source missing"
    );

    Ok(())
}
