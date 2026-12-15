use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeTimingConfig {
    pub maintenance_interval_ms: u64,
    pub rv_interval_ms: u64,
    pub market_retention_ms: u64,
    pub market_poll_interval_ms: u64,
    pub initial_market_timeout_ms: u64,
    pub warmup_request_timeout_ms: u64,
    pub failure_poll_interval_ms: u64,
    pub bridge_capacity: usize,
}
impl Default for RuntimeTimingConfig {
    fn default() -> Self {
        Self {
            maintenance_interval_ms: 10,
            rv_interval_ms: 1000,
            market_retention_ms: 30_000,
            market_poll_interval_ms: 1000,
            initial_market_timeout_ms: 60_000,
            warmup_request_timeout_ms: 20_000,
            failure_poll_interval_ms: 20,
            bridge_capacity: 10_000,
        }
    }
}
impl RuntimeTimingConfig {
    pub fn validate(&self) -> Result<()> {
        for (name, value) in [
            ("maintenanceIntervalMs", self.maintenance_interval_ms),
            ("rvIntervalMs", self.rv_interval_ms),
            ("marketPollIntervalMs", self.market_poll_interval_ms),
            ("initialMarketTimeoutMs", self.initial_market_timeout_ms),
            ("warmupRequestTimeoutMs", self.warmup_request_timeout_ms),
            ("failurePollIntervalMs", self.failure_poll_interval_ms),
        ] {
            validate_ms(value, name)?;
        }
        ensure!(
            self.market_retention_ms <= i64::MAX as u64 / 1_000_000,
            "runtimeTiming.marketRetentionMs 溢出"
        );
        ensure!(
            self.bridge_capacity > 0,
            "runtimeTiming.bridgeCapacity 必须为正整数"
        );
        Ok(())
    }
    pub fn market_retention_ns(&self) -> i64 {
        (self.market_retention_ms * 1_000_000) as i64
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelRuntimeConfig {
    pub rv_max_age_ms: u64,
}
impl Default for ModelRuntimeConfig {
    fn default() -> Self {
        Self {
            rv_max_age_ms: 5000,
        }
    }
}
impl ModelRuntimeConfig {
    pub fn validate(&self) -> Result<()> {
        validate_ms(self.rv_max_age_ms, "modelRuntime.rvMaxAgeMs")?;
        Ok(())
    }
}

fn validate_ms(value: u64, name: &str) -> Result<()> {
    ensure!(
        value > 0 && value <= i64::MAX as u64 / 1_000_000,
        "{name} 必须为正整数且可转换为纳秒"
    );
    Ok(())
}
