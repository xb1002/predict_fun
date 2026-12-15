use crate::config::RuntimeConfig;
use anyhow::Result;
use pm_contracts::auxiliary::{
    ADAPTER_VERSION, Capabilities, ExecutionMode, InstanceDescription, VERSION,
};

pub fn describe(config: &RuntimeConfig) -> Result<InstanceDescription> {
    let data = config.data()?;

    let mode = if config.execution_available() {
        ExecutionMode::Live
    } else if config.predict_execution.enabled {
        ExecutionMode::DryRun
    } else {
        ExecutionMode::Observation
    };
    let path =
        |p: &Option<std::path::PathBuf>| p.as_ref().map(|v| v.to_string_lossy().into_owned());
    Ok(InstanceDescription {
        schema_version: VERSION,
        adapter_version: ADAPTER_VERSION.into(),
        instance_id: config.trader_id.clone(),
        venue: pm_contracts::auxiliary::Venue::Predict,
        network: config.predict_execution.network.chain_id().to_string(),
        product: format!("{}-5m", config.symbol),
        symbol: config.symbol.clone(),
        execution_mode: mode,
        runtime_log: config
            .log_dir
            .as_ref()
            .map(|p| p.join("runtime.jsonl").to_string_lossy().into_owned()),
        evaluation_log: config.log_dir.as_ref().map(|p| {
            pm_archive::input::evaluation_path(&p.join("runtime.jsonl"))
                .to_string_lossy()
                .into_owned()
        }),
        capture_root: data.data_dir.to_string_lossy().into_owned(),
        runtime_state_dir: path(&config.state_dir),
        execution_state_dir: path(&config.predict_execution.state_dir),
        control_address: config.control.as_ref().map(|c| c.bind.to_string()),
        capabilities: Capabilities {
            sampled_fair: config.strategy_recording.enabled,
            evaluation_quotes: config.evaluation_recording_enabled,
            capture: data.capture.enabled && data.capture.replay_journal_enabled,
            account_facts: mode == ExecutionMode::Live,
            compact_state: true,
            prepare_state_archive: false,
            official_settlement: true,
        },
        monitoring: {
            use pm_contracts::monitoring::{Feature, FeatureCapability, Monitoring, Support};
            let mut features = std::collections::BTreeMap::new();
            for feature in [
                Feature::ModelProbability,
                Feature::EdgeEv,
                Feature::PricingReplay,
                Feature::TradingStatistics,
                Feature::RuntimeControl,
                Feature::GtcPatch,
                Feature::ExecutionReplay,
            ] {
                let supported = match feature {
                    Feature::ExecutionReplay | Feature::GtcPatch => false,
                    Feature::RuntimeControl => config.control.is_some(),
                    Feature::TradingStatistics => mode == ExecutionMode::Live,
                    _ => true,
                };
                let reason = if supported {
                    ""
                } else {
                    match feature {
                        Feature::ExecutionReplay => "predict_share_fee_execution_unavailable",
                        Feature::GtcPatch => "gtc_patch_unsupported",
                        Feature::TradingStatistics => "observation_account_unavailable",
                        _ => "control_unconfigured",
                    }
                };
                features.insert(
                    feature,
                    FeatureCapability {
                        support: if supported {
                            Support::Supported
                        } else {
                            Support::Unsupported
                        },
                        reason: reason.into(),
                        version: "monitor-venue-v1".into(),
                        strategies: if feature == Feature::RuntimeControl {
                            pm_strategies::available_strategies()
                                .iter()
                                .map(|s| (*s).into())
                                .collect()
                        } else {
                            vec![]
                        },
                    },
                );
            }
            Monitoring { features }
        },
    })
}
