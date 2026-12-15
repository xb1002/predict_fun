use anyhow::{Context, Result, ensure};
use pm_contracts::Validate;
use pm_market_data::LiveConfig;
use pm_strategies::{StrategyConfig, TAIL_IOC_V1, TAKER_IOC_V1, create_strategy};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

mod pricing;
mod settings;
pub use pricing::ModelKind;
pub use settings::{ModelRuntimeConfig, RuntimeTimingConfig};

pub use pm_pricing::venues::Venue;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ObservabilityConfig {
    pub enabled: bool,
    pub window_seconds: u64,
    pub summary_seconds: u64,
    pub slow_decision_us: u64,
}
impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            window_seconds: 10,
            summary_seconds: 60,
            slow_decision_us: 20_000,
        }
    }
}
impl ObservabilityConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.window_seconds > 0
                && self.summary_seconds >= self.window_seconds
                && self.summary_seconds <= i64::MAX as u64 / 1_000_000_000
                && self.slow_decision_us <= u64::MAX / 1000,
            "observability 配置无效"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct StrategyRecordingConfig {
    pub enabled: bool,
    pub sample_interval_ms: u64,
    pub evaluation_quote_interval_ms: u64,
    pub queue_capacity: usize,
    pub critical_queue_capacity: usize,
    pub batch_size: usize,
    pub fsync_every_records: usize,
    pub flush_interval_seconds: f64,
    pub segment_bytes: u64,
    pub segment_seconds: u64,
}
impl Default for StrategyRecordingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sample_interval_ms: 10,
            evaluation_quote_interval_ms: 10,
            queue_capacity: 50_000,
            critical_queue_capacity: 4_096,
            batch_size: 256,
            fsync_every_records: 1_000,
            flush_interval_seconds: 1.0,
            segment_bytes: 16 * 1024 * 1024,
            segment_seconds: 300,
        }
    }
}
impl StrategyRecordingConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.queue_capacity > 0
                && self.critical_queue_capacity > 0
                && self.batch_size > 0
                && self.fsync_every_records > 0
                && self.sample_interval_ms <= i64::MAX as u64 / 1_000_000
                && matches!(self.evaluation_quote_interval_ms, 10 | 50 | 100)
                && self.flush_interval_seconds > 0.0
                && std::time::Duration::try_from_secs_f64(self.flush_interval_seconds).is_ok(),
            "记录器配置无效"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct SnapshotSettings {
    pub pricing_horizon_lag_ms: u64,
}
impl Default for SnapshotSettings {
    fn default() -> Self {
        let config = pm_nautilus::snapshot::SnapshotConfig::default();
        Self {
            pricing_horizon_lag_ms: (config.pricing_horizon_lag_ns / 1_000_000) as u64,
        }
    }
}
impl SnapshotSettings {
    pub fn validate(&self) -> Result<()> {
        for (name, value) in [("pricingHorizonLagMs", self.pricing_horizon_lag_ms)] {
            ensure!(value <= i64::MAX as u64 / 1_000_000, "snapshot.{name} 溢出");
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeConfig {
    #[serde(default)]
    pub factors: crate::factors::FactorConfig,
    #[serde(default)]
    pub factor_models: crate::factor_models::Config,
    #[serde(default)]
    pub venue: Venue,
    #[serde(default)]
    pub runtime_timing: RuntimeTimingConfig,
    #[serde(default)]
    pub model_runtime: ModelRuntimeConfig,
    #[serde(default = "default_processing_budget")]
    pub max_local_processing_ms: u64,
    #[serde(default)]
    pub snapshot: SnapshotSettings,
    #[serde(default)]
    pub control: Option<crate::control::Config>,
    #[serde(default)]
    pub execution_client_enabled: bool,
    #[serde(default)]
    pub observability: ObservabilityConfig,
    #[serde(default)]
    pub predict_execution: crate::venue::predict::execution_config::PredictExecutionConfig,
    pub data_config: PathBuf,
    #[serde(default)]
    pub rv_artifact: PathBuf,
    pub pricing_artifact: PathBuf,
    pub model_kind: ModelKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fhs_calibration: Option<pm_models::activity_fhs::FhsCalibration>,
    #[serde(default = "default_lookahead")]
    pub lookahead_count: usize,
    #[serde(default = "default_balance_refresh")]
    pub account_balance_refresh_interval_seconds: f64,
    #[serde(default = "default_cancel_after")]
    pub gtc_cancel_after_ms: u64,
    #[serde(default = "default_cancel_mode")]
    pub gtc_cancel_mode: pm_contracts::GtcCancelMode,
    #[serde(default = "default_cancel_retry")]
    pub gtc_cancel_retry_interval_ms: u64,
    #[serde(default = "default_log_level")]
    pub log_level: String,
    #[serde(default)]
    pub strategy_recording: StrategyRecordingConfig,
    #[serde(default)]
    pub evaluation_recording_enabled: bool,
    #[serde(default = "default_symbol")]
    pub symbol: String,
    #[serde(default = "default_strategy")]
    pub strategy_name: String,
    #[serde(default = "empty_object")]
    pub strategy: serde_json::Value,
    #[serde(default = "default_trader")]
    pub trader_id: String,
    #[serde(default)]
    pub order_submission_enabled: bool,
    #[serde(default)]
    pub lightgbm_library: Option<PathBuf>,
    #[serde(default)]
    pub log_dir: Option<PathBuf>,
    #[serde(default)]
    pub state_dir: Option<PathBuf>,
    #[serde(default = "default_age")]
    pub max_spot_age_ms: u64,
    #[serde(default = "default_age")]
    pub max_book_age_ms: u64,
    #[serde(default = "default_sample")]
    pub record_interval_ms: u64,
    #[serde(default = "default_collateral")]
    pub signal_collateral: f64,
}
fn default_symbol() -> String {
    "btc".into()
}
fn default_lookahead() -> usize {
    1
}
fn default_balance_refresh() -> f64 {
    10.0
}
fn default_cancel_after() -> u64 {
    300
}
fn default_cancel_mode() -> pm_contracts::GtcCancelMode {
    // 新运行严格等待回执后撤单并重试；保留旧订单检查点的恢复语义。
    pm_contracts::GtcCancelMode::OnAckOnly
}
fn default_cancel_retry() -> u64 {
    200
}
fn default_log_level() -> String {
    "INFO".into()
}
fn default_strategy() -> String {
    TAKER_IOC_V1.into()
}
fn default_trader() -> String {
    "TRADER-PM-LIVE".into()
}
fn empty_object() -> serde_json::Value {
    serde_json::json!({})
}

fn default_age() -> u64 {
    5000
}
fn default_processing_budget() -> u64 {
    5
}
fn default_sample() -> u64 {
    10
}
fn default_collateral() -> f64 {
    0.0
}

impl RuntimeConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        Self::load_inner(path)
    }

    /// 描述实例只读取配置，不探测执行凭据。
    pub fn load_readonly(path: impl AsRef<Path>) -> Result<Self> {
        Self::load_inner(path)
    }

    fn load_inner(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().canonicalize()?;
        let base = path.parent().expect("配置绝对路径包含父目录");
        let mut raw: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
        let pricing_base = pricing::read(&mut raw, base)?;
        for key in ["modelKind", "strategyName"] {
            if let Some(value) = raw.get(key).and_then(|v| v.as_str()) {
                let normalized = value.trim().to_ascii_lowercase();
                raw[key] = serde_json::json!(normalized);
            }
        }
        if raw.get("strategyRecording").is_none() {
            raw["strategyRecording"] = serde_json::json!({});
        }
        ensure!(
            raw["strategyRecording"].is_object(),
            "strategyRecording 必须为对象"
        );
        if raw["strategyRecording"].get("enabled").is_none() {
            raw["strategyRecording"]["enabled"] =
                serde_json::json!(raw.get("logDir").is_some_and(|v| !v.is_null()));
        }
        if let Some(sample) = raw["strategyRecording"].get("sampleIntervalMs").cloned() {
            raw["recordIntervalMs"] = sample;
        } else if let Some(sample) = raw.get("recordIntervalMs").cloned() {
            raw["strategyRecording"]["sampleIntervalMs"] = sample;
        }
        let mut config: Self = serde_json::from_value(raw).context("解析实时配置失败")?;
        config.data_config = base.join(&config.data_config);
        for p in [
            &mut config.lightgbm_library,
            &mut config.log_dir,
            &mut config.state_dir,
            &mut config.predict_execution.state_dir,
        ]
        .into_iter()
        .flatten()
        {
            if p.is_relative() {
                *p = base.join(&*p);
            }
        }
        if let Some(control) = &mut config.control {
            if control.token_file.is_relative() {
                control.token_file = base.join(&control.token_file);
            }
            ensure!(
                control.bind.ip().is_loopback(),
                "运行时控制只允许 loopback 绑定"
            );
            ensure!(config.state_dir.is_some(), "启用控制必须配置 stateDir");
        }
        config.symbol = config.symbol.trim().to_ascii_lowercase();
        ensure!(
            !config.symbol.is_empty() && config.symbol.bytes().all(|b| b.is_ascii_alphanumeric()),
            "symbol 无效"
        );
        config.resolve_pricing(&pricing_base)?;
        ensure!(
            config.signal_collateral.is_finite() && config.signal_collateral >= 0.0,
            "signalCollateral 无效"
        );
        ensure!(config.lookahead_count > 0, "lookaheadCount 必须为正数");
        ensure!(
            config.account_balance_refresh_interval_seconds.is_finite()
                && config.account_balance_refresh_interval_seconds >= 0.0
                && config.account_balance_refresh_interval_seconds <= u64::MAX as f64 / 1e9,
            "账户查询间隔无效"
        );
        pm_control::GtcSettings {
            cancel_mode: config.gtc_cancel_mode,
            cancel_after_ms: config.gtc_cancel_after_ms,
            cancel_retry_interval_ms: config.gtc_cancel_retry_interval_ms,
        }
        .validate()?;
        let recording = &config.strategy_recording;
        config.observability.validate()?;
        recording.validate()?;
        ensure!(
            !config.evaluation_recording_enabled || recording.enabled,
            "实时评价报价记录要求启用 strategyRecording"
        );
        ensure!(
            !config.evaluation_recording_enabled
                || matches!(recording.sample_interval_ms, 10 | 50 | 100),
            "评价决策采样仅支持 10ms、50ms 或 100ms"
        );
        ensure!(
            !recording.enabled || config.log_dir.is_some(),
            "启用记录器必须配置 logDir"
        );
        config.log_level = config.log_level.trim().to_ascii_uppercase();
        ensure!(
            [
                "TRACE", "DEBUG", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL"
            ]
            .contains(&config.log_level.as_str()),
            "logLevel 无效"
        );
        ensure!(
            config.record_interval_ms <= i64::MAX as u64 / 1_000_000,
            "记录间隔溢出"
        );
        ensure!(
            !config.execution_available() || config.state_dir.is_some(),
            "启用真实发单必须配置 stateDir"
        );
        for age in [config.max_spot_age_ms, config.max_book_age_ms] {
            ensure!(age <= i64::MAX as u64 / 1_000_000, "行情时效溢出");
        }
        ensure!(
            config.max_local_processing_ms > 0
                && config.max_local_processing_ms <= i64::MAX as u64 / 1_000_000,
            "maxLocalProcessingMs 必须为正整数且可转换为纳秒"
        );
        config.runtime_timing.validate()?;
        nautilus_model::identifiers::TraderId::new_checked(&config.trader_id)?;
        create_strategy(&config.strategy_name, Some(config.strategy_config()?))?;
        config.validate_venue(false)?;
        Ok(config)
    }
    pub fn validate_venue(&self, preparation_probe: bool) -> Result<()> {
        self.validate_pricing()?;
        crate::venue::predict::validate(self, preparation_probe)
    }
    pub fn local_processing_budget_ns(&self) -> i64 {
        (self.max_local_processing_ms * 1_000_000) as i64
    }
    pub fn snapshot_config(&self) -> pm_nautilus::snapshot::SnapshotConfig {
        pm_nautilus::snapshot::SnapshotConfig {
            max_bbo_age_ns: (self.max_spot_age_ms * 1_000_000) as i64,
            max_book_age_ns: (self.max_book_age_ms * 1_000_000) as i64,
            pricing_horizon_lag_ns: (self.snapshot.pricing_horizon_lag_ms * 1_000_000) as i64,
        }
    }
    pub fn strategy_config(&self) -> Result<StrategyConfig> {
        match self.strategy_name.as_str() {
            TAKER_IOC_V1 => {
                let c: pm_strategies::TakerIocV1Config =
                    serde_json::from_value(self.strategy.clone())?;
                c.validate()?;
                Ok(StrategyConfig::Taker(c))
            }
            TAIL_IOC_V1 => {
                let c: pm_strategies::TailIocV1Config =
                    serde_json::from_value(self.strategy.clone())?;
                c.validate()?;
                Ok(StrategyConfig::Tail(c))
            }
            pm_strategies::SYMMETRIC_MAKER_V1 => {
                let c: pm_strategies::SymmetricMakerV1Config =
                    serde_json::from_value(self.strategy.clone())?;
                c.validate()?;
                Ok(StrategyConfig::Maker(c))
            }
            _ => anyhow::bail!("未知策略：{}", self.strategy_name),
        }
    }
    pub fn execution_available(&self) -> bool {
        self.execution_client_enabled
            || self.order_submission_enabled
            || (self.venue == Venue::Predict
                && self.predict_execution.enabled
                && !self.predict_execution.dry_run)
    }
    pub fn data(&self) -> Result<LiveConfig> {
        let data = LiveConfig::load(&self.data_config)?;
        let symbol = format!("{}usdt", self.symbol);
        ensure!(
            data.binance.as_ref().is_some_and(
                |b| b.enabled && b.symbols.iter().any(|s| s.eq_ignore_ascii_case(&symbol))
            ),
            "行情配置缺少该币种的 Binance 数据"
        );
        crate::venue::predict::configure_data(self, &data)?;
        Ok(data)
    }
}
