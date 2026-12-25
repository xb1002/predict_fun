use crate::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CaptureConfig {
    pub enabled: bool,
    /// 保存纳秒规范事件与采集顺序；统一实盘部署显式开启。
    pub replay_journal_enabled: bool,
    /// 仅改变replay的物理表示，读取时恢复原JSONL；旧格式可显式选择jsonl。
    pub replay_format: ReplayFormat,
    /// 未指定时：replay 开启则只保存规范流，否则保存兼容行情文件。
    pub compatibility_output_enabled: Option<bool>,
    pub finalization_mode: FinalizationMode,
    pub queue_capacity: usize,
    pub batch_size: usize,
    pub fsync_every_records: usize,
    pub idle_close_seconds: f64,
}
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ReplayFormat {
    Jsonl,
    #[default]
    Compact,
}
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum FinalizationMode {
    Inline,
    #[default]
    External,
}
impl Default for CaptureConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            replay_journal_enabled: false,
            replay_format: ReplayFormat::Compact,
            compatibility_output_enabled: None,
            finalization_mode: FinalizationMode::External,
            queue_capacity: 50_000,
            batch_size: 256,
            fsync_every_records: 1000,
            idle_close_seconds: 30.0,
        }
    }
}
impl CaptureConfig {
    pub fn writes_compatibility(&self) -> bool {
        self.compatibility_output_enabled
            .unwrap_or(!self.replay_journal_enabled)
    }

    pub fn validate(&self) -> Result<()> {
        ensure(
            self.queue_capacity > 0 && self.batch_size > 0 && self.fsync_every_records > 0,
            "capture capacities must be positive",
        )?;
        ensure(
            self.idle_close_seconds.is_finite() && self.idle_close_seconds > 0.0,
            "invalid capture idle timeout",
        )?;
        ensure(
            !self.enabled || self.replay_journal_enabled || self.writes_compatibility(),
            "capture requires replay or compatibility output",
        )
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BinanceConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "binance_ws_urls")]
    pub ws_urls: Vec<String>,
    #[serde(default)]
    pub rest_url: String,
    #[serde(default)]
    pub symbols: Vec<String>,
}
fn ten() -> f64 {
    10.0
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LiveConfig {
    pub data_dir: PathBuf,
    #[serde(default)]
    pub capture: CaptureConfig,
    pub binance: Option<BinanceConfig>,
    pub predict_public: Option<PredictConfig>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PredictConfig {
    pub enabled: bool,
    #[serde(default = "predict_ws_url")]
    pub ws_url: String,
    #[serde(default = "predict_ws_urls")]
    pub ws_urls: Vec<String>,
    #[serde(default = "predict_api_base_url")]
    pub api_base_url: String,
    #[serde(default = "predict_api_key_env")]
    pub api_key_env: String,
    // 兼容旧配置；市场发现已改用 REST，不再请求网页。
    #[serde(default = "predict_page_url", skip_serializing)]
    pub page_url: String,
    #[serde(default = "ten")]
    pub discovery_interval_seconds: f64,
    #[serde(default)]
    pub rest_polling: RestPollingConfig,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct RestPollingConfig {
    pub enabled: bool,
    pub interval_ms: u64,
    pub timeout_ms: u64,
    /// 仅在已确认共用 App 额度时配置，序号从 1 开始，与 IP 分组无关。
    pub shared_quota_groups: Vec<Vec<usize>>,
}

impl Default for RestPollingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_ms: 10,
            timeout_ms: 100,
            shared_quota_groups: vec![],
        }
    }
}
fn predict_ws_url() -> String {
    "wss://ws.predict.fun/ws".into()
}
fn predict_ws_urls() -> Vec<String> {
    vec![predict_ws_url(), predict_ws_url()]
}
const PREDICT_API_BASE_URL: &str = "https://api.d.predict.fun/v1";
fn predict_api_base_url() -> String {
    PREDICT_API_BASE_URL.into()
}
fn predict_api_key_env() -> String {
    "PREDICT_API_KEY".into()
}
fn predict_page_url() -> String {
    "https://predict.fun".into()
}
impl PredictConfig {
    pub fn validate(&self) -> Result<()> {
        ensure(
            self.ws_url == "wss://ws.predict.fun/ws"
                && !self.ws_urls.is_empty()
                && self
                    .ws_urls
                    .iter()
                    .all(|url| url == "wss://ws.predict.fun/ws")
                && matches!(
                    self.api_base_url.as_str(),
                    PREDICT_API_BASE_URL | "https://api.predict.fun/v1"
                )
                && self.page_url == "https://predict.fun",
            "Predict requires verified public endpoints",
        )?;
        ensure(
            self.api_key_env != "PREDICT_API_KEY_POOL"
                && self.api_key_env.starts_with("PREDICT_")
                && self.api_key_env.len() > "PREDICT_".len()
                && self
                    .api_key_env
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
            "Predict discovery requires a PREDICT_ API key environment variable name",
        )?;
        if self.rest_polling.enabled {
            ensure(
                self.rest_polling.interval_ms > 0 && self.rest_polling.timeout_ms > 0,
                "Predict REST polling intervalMs and timeoutMs must be positive",
            )?;
        }
        ensure(
            self.discovery_interval_seconds.is_finite() && self.discovery_interval_seconds >= 1.0,
            "invalid Predict discovery interval",
        )
    }
}
impl LiveConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().canonicalize()?;
        let mut config: Self = serde_json::from_slice(&std::fs::read(&path)?)?;
        if config.data_dir.is_relative() {
            config.data_dir = path.parent().unwrap().join(&config.data_dir);
        }
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        self.capture.validate()?;
        let mut enabled = false;
        if let Some(c) = &self.predict_public
            && c.enabled
        {
            c.validate()?;
            enabled = true;
        }
        if let Some(c) = &self.binance
            && c.enabled
        {
            enabled = true;
            validate_urls(&c.ws_urls)?;
            validate_http_url(&c.rest_url)?;
            ensure(
                !c.rest_url.is_empty()
                    && !c.symbols.is_empty()
                    && c.symbols.iter().all(|s| !s.is_empty()),
                "invalid Binance configuration",
            )?;
        }
        ensure(enabled, "at least one source must be enabled")
    }
}
fn validate_urls(urls: &[String]) -> Result<()> {
    ensure(
        !urls.is_empty() && urls.iter().all(|v| !v.trim().is_empty()),
        "at least one nonempty WebSocket URL required",
    )?;
    for value in urls {
        let url = reqwest::Url::parse(value)
            .map_err(|error| crate::Error::Invalid(format!("invalid WebSocket URL: {error}")))?;
        ensure(
            matches!(url.scheme(), "ws" | "wss") && url.host_str().is_some(),
            "WebSocket URL requires ws/wss and a host",
        )?;
    }
    Ok(())
}
fn binance_ws_urls() -> Vec<String> {
    vec![
        "wss://stream.binance.com:9443/stream".into(),
        "wss://data-stream.binance.vision/stream".into(),
    ]
}
fn validate_http_url(value: &str) -> Result<()> {
    let url = reqwest::Url::parse(value)
        .map_err(|error| crate::Error::Invalid(format!("invalid HTTP URL: {error}")))?;
    ensure(
        matches!(url.scheme(), "http" | "https") && url.host_str().is_some(),
        "HTTP URL requires http/https and a host",
    )
}
