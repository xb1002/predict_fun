use anyhow::Result;
use pm_runtime::{
    config::RuntimeConfig,
    venue::predict::{
        execution::assemble,
        execution_config::{ProcessSecretProvider, SecretProvider},
        wallet::WalletExecution,
    },
};
use std::process::Command;

#[test]
fn credential_namespaces_are_isolated_in_clean_child_processes() -> Result<()> {
    for mode in ["predict-eoa", "predict-account", "predict-observation"] {
        let directory = tempfile::tempdir()?;
        let mut command = Command::new(std::env::current_exe()?);
        command.env_clear();
        for name in ["PATH", "SystemRoot", "WINDIR", "TEMP", "TMP"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        command
            .args([
                "--exact",
                "isolated_process_assembly_probe",
                "--ignored",
                "--nocapture",
            ])
            .env("PREDICT_FIXTURE_MODE", mode)
            .env("PREDICT_FIXTURE_STATE", directory.path());
        if matches!(mode, "predict-eoa" | "predict-account") {
            command
                .env(
                    "PREDICT_WALLET_MODE",
                    if mode == "predict-account" {
                        "predict_account"
                    } else {
                        "eoa"
                    },
                )
                .env(
                    "PREDICT_ACCOUNT_ADDRESS",
                    if mode == "predict-account" {
                        "0x1111111111111111111111111111111111111111"
                    } else {
                        "<unused placeholder>"
                    },
                )
                .env("PREDICT_PRIVATE_KEY", format!("0x{:064x}", 1))
                .env("PREDICT_API_KEY", "fixture-key")
                .env("PREDICT_RPC_URL", "https://rpc.invalid");
        }
        let output = command.output()?;
        assert!(
            output.status.success(),
            "isolated {mode} failed: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        println!("{mode}: isolated subprocess exit=0");
    }
    Ok(())
}

#[test]
#[ignore = "only launched by isolated credential subprocess test"]
fn isolated_process_assembly_probe() -> Result<()> {
    let mode = std::env::var("PREDICT_FIXTURE_MODE")?;
    assert!(!std::env::vars_os().any(|(name, _)| {
        let name = name.to_string_lossy();
        name == "PM_PRIVATE_KEY"
    }));
    let executing = matches!(mode.as_str(), "predict-eoa" | "predict-account");
    if !executing {
        for name in [
            "PREDICT_PRIVATE_KEY",
            "PREDICT_API_KEY",
            "PREDICT_RPC_URL",
            "PREDICT_API_JWT",
        ] {
            assert!(std::env::var_os(name).is_none());
        }
    }
    let config: RuntimeConfig = serde_json::from_value(serde_json::json!({
        "venue":"predict",
        "modelKind":"har_fhs","dataConfig":"unused","rvArtifact":"unused","pricingArtifact":"unused",
        "executionClientEnabled":false,"orderSubmissionEnabled":false,
        "predictExecution":{"enabled":executing,"dryRun":true,"walletAddress":"0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf","stateDir":std::env::var("PREDICT_FIXTURE_STATE")?}
    }))?;
    config.validate_venue(false)?;
    struct Counted(std::cell::RefCell<Vec<String>>);
    impl SecretProvider for Counted {
        fn get(&self, name: &str) -> Result<Option<String>> {
            self.0.borrow_mut().push(name.into());
            ProcessSecretProvider.get(name)
        }
    }
    let provider = Counted(Default::default());
    let assembly = assemble(&config, &provider)?;
    assert_eq!(assembly.is_some(), executing);
    assert_eq!(provider.0.borrow().is_empty(), !executing);
    if let Some(assembly) = assembly {
        let wallet = WalletExecution::new(&config.predict_execution, &assembly.secrets)?;
        assert_eq!(
            wallet.signing_wallet().to_string().to_ascii_lowercase(),
            config
                .predict_execution
                .wallet_address
                .as_deref()
                .unwrap()
                .to_ascii_lowercase()
        );
        assert_eq!(
            wallet.signing_wallet() != wallet.trading_account(),
            mode == "predict-account"
        );
        assert_eq!(
            provider
                .0
                .borrow()
                .iter()
                .any(|name| name == "PREDICT_ACCOUNT_ADDRESS"),
            mode == "predict-account"
        );
        assert!(assembly.state.records().is_empty());
    }
    Ok(())
}
