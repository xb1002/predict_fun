//! 监控公共上下文与功能能力；瞬时 readiness 不属于静态支持状态。
use crate::auxiliary::Venue;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Feature {
    ModelProbability,
    EdgeEv,
    PricingReplay,
    ExecutionReplay,
    TradingStatistics,
    RuntimeControl,
    GtcPatch,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Support {
    Supported,
    Unsupported,
    #[default]
    Unknown,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct FeatureCapability {
    pub support: Support,
    pub reason: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub strategies: Vec<String>,
}
impl FeatureCapability {
    pub fn available(&self) -> bool {
        self.support == Support::Supported
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct Monitoring {
    #[serde(default)]
    pub features: BTreeMap<Feature, FeatureCapability>,
}
impl Monitoring {
    pub fn feature(&self, feature: Feature) -> FeatureCapability {
        self.features
            .get(&feature)
            .cloned()
            .unwrap_or_else(|| FeatureCapability {
                reason: "capability_unknown".into(),
                ..Default::default()
            })
    }
}

/// 显式关联允许历史数据不关联活动实例，一个实例可覆盖多个产品。
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MonitorAssociation {
    pub dataset_id: String,
    pub source_id: Option<String>,
    pub runtime_id: Option<String>,
    pub instance_id: String,
    pub venue: Venue,
    pub network: String,
    pub products: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct AppliedSettings {
    pub run_id: String,
    pub instance_id: String,
    pub timestamp_ns: Option<i64>,
    pub parameter_revision: Option<u64>,
    pub strategy_name: String,
    pub strategy: serde_json::Value,
    pub gtc: Option<serde_json::Value>,
    pub submission_enabled: bool,
}
impl AppliedSettings {
    /// 旧 Predict 记录只读取实际保存的生效时刻，不使用接收时刻补齐。
    pub fn from_record(row: &serde_json::Value) -> Option<Self> {
        let settings = row.get("settings").unwrap_or(row);
        Some(Self {
            run_id: row.get("run_id")?.as_str()?.into(),
            instance_id: row
                .get("instance_id")
                .or_else(|| settings.get("trader_id"))
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .into(),
            timestamp_ns: row
                .get("timestamp_ns")
                .and_then(|v| v.as_i64())
                .or_else(|| settings.get("applied_at_ns").and_then(|v| v.as_i64())),
            parameter_revision: row
                .get("parameter_revision")
                .and_then(|v| v.as_u64())
                .or_else(|| settings.get("revision").and_then(|v| v.as_u64())),
            strategy_name: settings.get("strategy_name")?.as_str()?.into(),
            strategy: settings.get("strategy")?.clone(),
            gtc: settings.get("gtc").filter(|v| !v.is_null()).cloned(),
            submission_enabled: row
                .get("submission_enabled")
                .or_else(|| settings.get("order_submission_enabled"))?
                .as_bool()?,
        })
    }
}
