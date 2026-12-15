use super::{
    execution_config::{PredictExecutionSecrets, SecretProvider, load_secrets},
    execution_state::{PredictExecutionState, PredictStateIdentity},
};
use crate::config::{RuntimeConfig, Venue};
use anyhow::{Result, ensure};
use pm_nautilus::execution_binding::ExecutionBinding;

pub struct PredictExecutionAssembly {
    pub binding: ExecutionBinding,
    pub secrets: PredictExecutionSecrets,
    pub state: PredictExecutionState,
}

pub(super) fn validate(config: &RuntimeConfig) -> Result<()> {
    let execution = &config.predict_execution;
    execution.validate()?;
    ensure!(
        !execution.enabled || config.state_dir != execution.state_dir,
        "Predict execution stateDir must be distinct from observation/runtime stateDir"
    );
    Ok(())
}

pub fn assemble(
    config: &RuntimeConfig,
    provider: &impl SecretProvider,
) -> Result<Option<PredictExecutionAssembly>> {
    if config.venue != Venue::Predict || !config.predict_execution.enabled {
        return Ok(None);
    }
    let execution = &config.predict_execution;
    validate(config)?;
    let secrets = load_secrets(execution, provider)?.expect("enabled execution has secrets");
    let wallet = execution
        .wallet_address
        .as_ref()
        .expect("validated wallet address");
    let maker = secrets.predict_account.as_ref().unwrap_or(wallet);
    let mut state = PredictExecutionState::open(
        execution.state_dir.as_deref().expect("validated stateDir"),
        &PredictStateIdentity {
            schema_version: 2,
            wallet_mode: secrets.wallet_mode,
            chain_id: execution.chain_id.expect("validated chainId"),
            wallet_address: wallet.to_ascii_lowercase(),
            maker_address: maker.to_ascii_lowercase(),
            trader_id: config.trader_id.clone(),
        },
    )?;
    state.sync_on_terminal = execution.sync_on_terminal;
    let account = nautilus_model::identifiers::AccountId::new_checked(format!(
        "PREDICT-{}",
        maker.to_ascii_lowercase()
    ))?;
    Ok(Some(PredictExecutionAssembly {
        binding: pm_nautilus::venue::predict::execution_binding(
            account,
            "predict:account-reconciliation",
        ),
        secrets,
        state,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct UnavailableSecrets;
    impl SecretProvider for UnavailableSecrets {
        fn get(&self, _: &str) -> Result<Option<String>> {
            panic!("observation/foreign venue must not read execution secrets")
        }
    }

    #[test]
    fn observation_skips_predict_assembly() {
        let config: RuntimeConfig = serde_json::from_value(serde_json::json!({
            "venue":"predict", "modelKind":"har_fhs", "dataConfig":"unused", "rvArtifact":"unused", "pricingArtifact":"unused"
        })).unwrap();
        assert!(assemble(&config, &UnavailableSecrets).unwrap().is_none());
    }

    struct FixtureSecrets;
    impl SecretProvider for FixtureSecrets {
        fn get(&self, name: &str) -> Result<Option<String>> {
            Ok(match name {
                "PREDICT_WALLET_MODE" => Some("eoa".into()),
                "PREDICT_RPC_URL" => Some("https://rpc.invalid".into()),
                "PREDICT_PRIVATE_KEY" => Some("ab".repeat(32)),
                "PREDICT_API_KEY" => Some("fixture-key".into()),
                "PREDICT_API_JWT" => None,
                _ => panic!("Unexpected secret namespace {name}"),
            })
        }
    }

    #[test]
    fn enabled_assembly_owns_predict_identity_and_state() {
        let dir = tempfile::tempdir().unwrap();
        let config: RuntimeConfig = serde_json::from_value(serde_json::json!({
            "venue":"predict", "modelKind":"har_fhs", "dataConfig":"unused", "rvArtifact":"unused", "pricingArtifact":"unused",
            "predictExecution": {"enabled":true,"walletAddress":"0x0000000000000000000000000000000000000001","stateDir":dir.path(),"syncOnTerminal":true}
        })).unwrap();
        let mut conflicting = config.clone();
        conflicting.state_dir = config.predict_execution.state_dir.clone();
        assert!(conflicting.validate_venue(false).is_err());
        assert!(assemble(&conflicting, &UnavailableSecrets).is_err());
        assert!(!dir.path().join("predict-execution.json").exists());

        let assembly = assemble(&config, &FixtureSecrets).unwrap().unwrap();
        assert!(assembly.state.sync_on_terminal);
        assert_eq!(assembly.binding.venue.as_str(), "PREDICT");
        assert!(dir.path().join("predict-execution.json").is_file());
        assert!(assemble(&config, &FixtureSecrets).is_err());
        drop(assembly);
        assert!(assemble(&config, &FixtureSecrets).unwrap().is_some());
    }
}
