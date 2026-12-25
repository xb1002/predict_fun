use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PredictNetwork {
    #[default]
    Mainnet,
    Testnet,
}

impl PredictNetwork {
    pub fn chain_id(self) -> u64 {
        match self {
            Self::Mainnet => 56,
            Self::Testnet => 97,
        }
    }

    pub fn api_base_url(self) -> &'static str {
        match self {
            Self::Mainnet => "https://api.d.predict.fun",
            Self::Testnet => "https://api-testnet.predict.fun",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PredictWalletMode {
    #[default]
    Eoa,
    PredictAccount,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionHttpConfig {
    pub submit_connections: usize,
    pub cancel_connections: usize,
    pub order_query_connections: usize,
    pub general_query_connections: usize,
    pub warmup_enabled: bool,
    pub keep_warm_idle_ms: u64,
}

impl Default for ExecutionHttpConfig {
    fn default() -> Self {
        Self {
            submit_connections: 10,
            cancel_connections: 3,
            order_query_connections: 3,
            general_query_connections: 2,
            warmup_enabled: true,
            keep_warm_idle_ms: 15_000,
        }
    }
}

impl ExecutionHttpConfig {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            [
                self.submit_connections,
                self.cancel_connections,
                self.order_query_connections,
                self.general_query_connections,
            ]
            .into_iter()
            .all(|n| (1..=32).contains(&n)),
            "Predict HTTP connection counts must be in 1..=32"
        );
        ensure!(
            (1_000..=60_000).contains(&self.keep_warm_idle_ms),
            "Predict HTTP keepWarmIdleMs must be in 1000..=60000"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct PredictExecutionConfig {
    pub http: ExecutionHttpConfig,
    pub enabled: bool,
    pub network: PredictNetwork,
    pub chain_id: Option<u64>,
    pub api_base_url: Option<String>,
    pub websocket_url: Option<String>,
    pub wallet_mode_env: String,
    pub api_key_env: String,
    pub jwt_env: String,
    pub rpc_url_env: String,
    pub private_key_env: String,
    pub account_address_env: String,
    pub wallet_address: Option<String>,
    pub predict_account: Option<String>,
    pub state_dir: Option<PathBuf>,
    pub dry_run: bool,
    pub allow_approval_transactions: bool,
    pub sync_on_terminal: bool,
    /// 实盘 Maker 从首条追加起合并刷盘，0 恢复同步模式，syncOnTerminal 优先。
    pub journal_sync_interval_ms: u64,
    pub slippage_bps: u16,
}

impl Default for PredictExecutionConfig {
    fn default() -> Self {
        Self {
            http: ExecutionHttpConfig::default(),
            enabled: false,
            network: PredictNetwork::Mainnet,
            chain_id: Some(56),
            api_base_url: Some(PredictNetwork::Mainnet.api_base_url().into()),
            websocket_url: Some("wss://ws.predict.fun/ws".into()),
            wallet_mode_env: "PREDICT_WALLET_MODE".into(),
            api_key_env: "PREDICT_API_KEY".into(),
            jwt_env: "PREDICT_API_JWT".into(),
            rpc_url_env: "PREDICT_RPC_URL".into(),
            private_key_env: "PREDICT_PRIVATE_KEY".into(),
            account_address_env: "PREDICT_ACCOUNT_ADDRESS".into(),
            wallet_address: None,
            predict_account: None,
            state_dir: None,
            dry_run: true,
            allow_approval_transactions: false,
            sync_on_terminal: false,
            journal_sync_interval_ms: 50,
            slippage_bps: 0,
        }
    }
}

impl PredictExecutionConfig {
    // 执行客户端统一追加 /v1。只返回通过网络白名单校验的源地址。
    pub(super) fn api_origin(&self) -> Result<String> {
        let api_url = self
            .api_base_url
            .as_deref()
            .context("Predict execution requires apiBaseUrl")?;
        let parsed = reqwest::Url::parse(api_url).context("Predict apiBaseUrl is invalid")?;
        let origin = parsed.origin().ascii_serialization();
        let public_mainnet =
            self.network == PredictNetwork::Mainnet && origin == "https://api.predict.fun";
        ensure!(
            parsed.scheme() == "https"
                && (origin == self.network.api_base_url() || public_mainnet)
                && parsed.username().is_empty()
                && parsed.password().is_none()
                && parsed.query().is_none()
                && parsed.fragment().is_none()
                && matches!(parsed.path(), "/" | "/v1" | "/v1/"),
            "Predict apiBaseUrl does not match network"
        );
        Ok(origin)
    }

    pub fn validate(&self) -> Result<()> {
        self.http.validate()?;
        ensure!(
            self.slippage_bps <= 10_000,
            "Predict slippageBps exceeds 10000"
        );
        ensure!(
            self.journal_sync_interval_ms <= 1_000,
            "Predict journalSyncIntervalMs exceeds 1000"
        );
        if !self.enabled {
            return Ok(());
        }

        let chain_id = self
            .chain_id
            .context("Predict execution requires chainId")?;
        ensure!(
            chain_id == self.network.chain_id(),
            "Predict chainId does not match network"
        );
        self.api_origin()?;
        let websocket_url = self
            .websocket_url
            .as_deref()
            .context("Predict execution requires websocketUrl")?;
        let websocket =
            reqwest::Url::parse(websocket_url).context("Predict websocketUrl is invalid")?;
        ensure!(
            websocket.scheme() == "wss"
                && websocket.host_str() == Some("ws.predict.fun")
                && websocket.username().is_empty()
                && websocket.password().is_none()
                && websocket.query().is_none()
                && websocket.fragment().is_none(),
            "Predict websocketUrl must use wss without credentials or query"
        );
        ensure!(
            [
                &self.wallet_mode_env,
                &self.api_key_env,
                &self.jwt_env,
                &self.rpc_url_env,
                &self.private_key_env,
                &self.account_address_env,
            ]
            .into_iter()
            .all(|name| valid_env_name(name)),
            "Predict secret environment variable name is invalid"
        );
        ensure!(
            self.state_dir
                .as_ref()
                .is_some_and(|dir| !dir.as_os_str().is_empty()),
            "Predict execution requires stateDir"
        );
        ensure!(
            self.wallet_address.as_deref().is_some_and(valid_address),
            "Predict execution requires walletAddress"
        );
        if let Some(address) = &self.predict_account {
            ensure!(valid_address(address), "Predict predictAccount is invalid");
        }
        Ok(())
    }
}

pub trait SecretProvider {
    fn get(&self, name: &str) -> Result<Option<String>>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ProcessSecretProvider;

impl SecretProvider for ProcessSecretProvider {
    fn get(&self, name: &str) -> Result<Option<String>> {
        match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                anyhow::bail!("环境变量 {name} 不是有效文本")
            }
        }
    }
}

pub struct PredictExecutionSecrets {
    pub wallet_mode: PredictWalletMode,
    pub api_key: Option<String>,
    pub jwt: Option<String>,
    pub rpc_url: String,
    pub private_key: String,
    pub predict_account: Option<String>,
}

impl std::fmt::Debug for PredictExecutionSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PredictExecutionSecrets")
            .field("wallet_mode", &self.wallet_mode)
            .field("api_key", &"[REDACTED]")
            .field("jwt", &self.jwt.as_ref().map(|_| "[REDACTED]"))
            .field("rpc_url", &"[REDACTED]")
            .field("private_key", &"[REDACTED]")
            .field("predict_account", &self.predict_account)
            .finish()
    }
}

pub fn load_secrets(
    config: &PredictExecutionConfig,
    provider: &impl SecretProvider,
) -> Result<Option<PredictExecutionSecrets>> {
    if !config.enabled {
        return Ok(None);
    }
    config.validate()?;

    let required = |name: &str| -> Result<String> {
        provider
            .get(name)?
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| anyhow::anyhow!("缺少或为空的环境变量 {name}"))
    };
    let optional = |name: &str| -> Result<Option<String>> {
        Ok(provider.get(name)?.filter(|value| !value.trim().is_empty()))
    };
    let wallet_mode = match required(&config.wallet_mode_env)?.as_str() {
        "eoa" => PredictWalletMode::Eoa,
        "predict_account" => PredictWalletMode::PredictAccount,
        _ => anyhow::bail!(
            "环境变量 {} 必须为 eoa 或 predict_account",
            config.wallet_mode_env
        ),
    };
    let predict_account = if wallet_mode == PredictWalletMode::PredictAccount {
        let address = config
            .predict_account
            .clone()
            .or(optional(&config.account_address_env)?)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Predict Account 模式缺少环境变量 {}",
                    config.account_address_env
                )
            })?;
        ensure!(valid_address(&address), "Predict Account 地址格式无效");
        Some(address)
    } else {
        None
    };
    let rpc_url = required(&config.rpc_url_env)?;
    let parsed_rpc = reqwest::Url::parse(&rpc_url).context("Predict RPC URL 格式无效")?;
    ensure!(
        matches!(parsed_rpc.scheme(), "http" | "https"),
        "Predict RPC URL 必须使用 HTTP(S)"
    );

    let api_key = if config.network == PredictNetwork::Mainnet {
        Some(required(&config.api_key_env)?)
    } else {
        optional(&config.api_key_env)?
    };
    let private_key = required(&config.private_key_env)?;
    let digits = private_key.strip_prefix("0x").unwrap_or(&private_key);
    ensure!(
        digits.len() == 64 && digits.bytes().all(|c| c.is_ascii_hexdigit()),
        "环境变量 {} 私钥格式无效",
        config.private_key_env
    );
    Ok(Some(PredictExecutionSecrets {
        wallet_mode,
        api_key,
        jwt: optional(&config.jwt_env)?,
        rpc_url,
        private_key,
        predict_account,
    }))
}

fn valid_env_name(name: &str) -> bool {
    name != "PREDICT_API_KEY_POOL"
        && name.starts_with("PREDICT_")
        && name
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

fn valid_address(address: &str) -> bool {
    address.len() == 42
        && address.starts_with("0x")
        && address[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::RefCell, collections::HashMap};

    fn enabled_config() -> PredictExecutionConfig {
        PredictExecutionConfig {
            enabled: true,
            wallet_address: Some("0x0000000000000000000000000000000000000001".into()),
            state_dir: Some("predict-state".into()),
            ..Default::default()
        }
    }

    #[derive(Default)]
    struct TestSecrets {
        values: HashMap<String, String>,
        reads: RefCell<Vec<String>>,
    }

    impl SecretProvider for TestSecrets {
        fn get(&self, name: &str) -> Result<Option<String>> {
            self.reads.borrow_mut().push(name.into());
            Ok(self.values.get(name).cloned())
        }
    }

    #[test]
    fn disabled_predict_execution_keeps_observation_defaults_valid() {
        assert!(PredictExecutionConfig::default().validate().is_ok());
    }

    #[test]
    fn maker_journal_interval_defaults_to_fifty_ms_and_allows_sync_fallback() {
        let defaults: PredictExecutionConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(defaults.journal_sync_interval_ms, 50);
        for ms in [0, 10, 1_000, 1_001] {
            let config: PredictExecutionConfig =
                serde_json::from_value(serde_json::json!({"journalSyncIntervalMs": ms})).unwrap();
            assert_eq!(config.journal_sync_interval_ms, ms);
            assert_eq!(config.validate().is_ok(), ms <= 1_000);
        }
    }

    #[test]
    fn enabled_predict_execution_requires_complete_network_and_account_config() {
        let mut config = PredictExecutionConfig {
            enabled: true,
            ..Default::default()
        };
        assert!(config.validate().is_err());

        config.state_dir = Some("predict-state".into());
        config.wallet_address = enabled_config().wallet_address;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn enabled_predict_execution_rejects_network_mismatch_and_bad_wallet() {
        let mut config = PredictExecutionConfig {
            enabled: true,
            network: PredictNetwork::Testnet,
            predict_account: Some("0x0000000000000000000000000000000000000001".into()),
            wallet_address: enabled_config().wallet_address,
            state_dir: Some("predict-state".into()),
            ..Default::default()
        };
        assert!(config.validate().is_err());

        config.chain_id = Some(97);
        config.api_base_url = Some(PredictNetwork::Testnet.api_base_url().into());
        assert!(config.validate().is_ok());

        config.predict_account = Some("not-an-address".into());
        assert!(config.validate().is_err());
    }

    #[test]
    fn enabled_predict_execution_rejects_foreign_websocket_host() {
        let mut config = enabled_config();
        config.websocket_url = Some("wss://example.invalid/ws".into());
        assert!(config.validate().is_err());
    }

    #[test]
    fn disabled_execution_does_not_read_secrets() {
        let provider = TestSecrets::default();
        assert!(
            load_secrets(&PredictExecutionConfig::default(), &provider)
                .unwrap()
                .is_none()
        );
        assert!(provider.reads.borrow().is_empty());
    }

    #[test]
    fn eoa_secret_loading_ignores_predict_account_address() {
        let provider = TestSecrets {
            values: HashMap::from([
                ("PREDICT_WALLET_MODE".into(), "eoa".into()),
                ("PREDICT_API_KEY".into(), "test-api-key".into()),
                ("PREDICT_RPC_URL".into(), "https://rpc.example".into()),
                ("PREDICT_PRIVATE_KEY".into(), "ab".repeat(32)),
            ]),
            ..Default::default()
        };
        let config = enabled_config();
        let secrets = load_secrets(&config, &provider).unwrap().unwrap();
        assert_eq!(secrets.wallet_mode, PredictWalletMode::Eoa);
        assert!(secrets.predict_account.is_none());
        assert!(
            !provider
                .reads
                .borrow()
                .contains(&config.account_address_env)
        );
        let debug = format!("{secrets:?}");
        assert!(!debug.contains("test-api-key"));
        assert!(!debug.contains(&"ab".repeat(32)));
    }

    #[test]
    fn missing_secrets_report_names_without_values() {
        let provider = TestSecrets {
            values: HashMap::from([("PREDICT_WALLET_MODE".into(), "eoa".into())]),
            ..Default::default()
        };
        let config = enabled_config();
        let error = load_secrets(&config, &provider).unwrap_err().to_string();
        assert!(error.contains("PREDICT_RPC_URL"));
        assert!(!error.contains("test-private-key"));
    }

    #[test]
    fn invalid_wallet_mode_is_rejected() {
        let provider = TestSecrets {
            values: HashMap::from([("PREDICT_WALLET_MODE".into(), "proxy".into())]),
            ..Default::default()
        };
        let config = enabled_config();
        assert!(
            load_secrets(&config, &provider)
                .unwrap_err()
                .to_string()
                .contains("PREDICT_WALLET_MODE")
        );
    }

    #[test]
    fn predict_network_defaults_are_explicit() {
        assert_eq!(PredictNetwork::Mainnet.chain_id(), 56);
        assert_eq!(PredictNetwork::Testnet.chain_id(), 97);
    }

    #[test]
    fn execution_api_allows_only_the_selected_network_and_known_paths() {
        let mut config = enabled_config();
        assert_eq!(config.api_origin().unwrap(), "https://api.d.predict.fun");
        for host in ["https://api.predict.fun", "https://api.d.predict.fun"] {
            for suffix in ["", "/", "/v1", "/v1/"] {
                config.api_base_url = Some(format!("{host}{suffix}"));
                config.validate().unwrap();
                assert_eq!(config.api_origin().unwrap(), host);
            }
        }
        for url in [
            "http://api.d.predict.fun",
            "https://api.d.predict.fun.example.org",
            "https://user:pass@api.d.predict.fun",
            "https://api.d.predict.fun:8080",
            "https://api.d.predict.fun/v1/orders",
            "https://api.d.predict.fun/v1?key=1",
            "https://api.d.predict.fun/#fragment",
        ] {
            config.api_base_url = Some(url.into());
            assert!(config.validate().is_err(), "{url}");
        }
        config.network = PredictNetwork::Testnet;
        config.chain_id = Some(97);
        for url in ["https://api.d.predict.fun/v1", "https://api.predict.fun/v1"] {
            config.api_base_url = Some(url.into());
            assert!(config.validate().is_err(), "{url}");
        }
        config.api_base_url = Some("https://api-testnet.predict.fun/v1".into());
        config.validate().unwrap();
    }

    #[test]
    fn enabled_execution_rejects_cross_network_endpoint_and_foreign_secret_names() {
        let mut config = enabled_config();
        config.api_base_url = Some(PredictNetwork::Testnet.api_base_url().into());
        assert!(config.validate().is_err());
        config.api_base_url = Some(PredictNetwork::Mainnet.api_base_url().into());
        config.api_key_env = "PREDICT_API_KEY_POOL".into();
        assert!(config.validate().is_err());
        config.api_key_env = "OTHER_API_KEY".into();
        assert!(config.validate().is_err());
        config.api_key_env = "PREDICT_API_KEY".into();
        config.chain_id = None;
        assert!(config.validate().is_err());
    }
    #[test]
    fn slippage_defaults_and_bounds_match_market_request_units() {
        let legacy: PredictExecutionConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(legacy.slippage_bps, 0);
        for bps in [0, 100, 10_000] {
            let config: PredictExecutionConfig =
                serde_json::from_value(serde_json::json!({"slippageBps": bps})).unwrap();
            config.validate().unwrap();
            assert_eq!(serde_json::to_value(config).unwrap()["slippageBps"], bps);
        }
        let invalid: PredictExecutionConfig =
            serde_json::from_value(serde_json::json!({"slippageBps": 10_001})).unwrap();
        assert!(invalid.validate().is_err());
        assert!(
            serde_json::from_value::<PredictExecutionConfig>(
                serde_json::json!({"slippageBps": -1})
            )
            .is_err()
        );
    }
}
