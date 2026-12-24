use anyhow::{Context, Result, ensure};
use pm_contracts::Validate;
use pm_strategies::{
    SYMMETRIC_MAKER_V1, SYMMETRIC_MAKER_V2, StrategyConfig, TAIL_IOC_V1, TAIL_V2, TAKER_IOC_V1,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fs, io::Write, path::Path};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Update {
    pub request_id: String,
    pub expected_revision: u64,
    #[serde(default)]
    pub strategy_patch: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gtc_patch: Option<GtcPatch>,
    #[serde(default)]
    pub order_submission_enabled: Option<bool>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct GtcSettings {
    #[serde(default)]
    pub cancel_mode: pm_contracts::GtcCancelMode,
    pub cancel_after_ms: u64,
    pub cancel_retry_interval_ms: u64,
}
impl GtcSettings {
    pub fn validate(&self) -> Result<()> {
        for (name, value) in [
            ("cancel_after_ms", self.cancel_after_ms),
            ("cancel_retry_interval_ms", self.cancel_retry_interval_ms),
        ] {
            ensure!(
                value > 0 && value <= i64::MAX as u64 / 1_000_000,
                "GTC {name} 必须为正整数且可转换为纳秒"
            );
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct GtcPatch {
    pub cancel_mode: Option<pm_contracts::GtcCancelMode>,
    pub cancel_after_ms: Option<u64>,
    pub cancel_retry_interval_ms: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Settings {
    pub schema_version: u32,
    pub revision: u64,
    pub trader_id: String,
    pub symbol: String,
    pub strategy_name: String,
    pub strategy: Value,
    // 旧控制版本未保存撤单配置；恢复时保留启动配置，不能用默认值覆盖。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gtc: Option<GtcSettings>,
    pub order_submission_enabled: bool,
    pub applied_at_ns: i64,
    pub request: Option<Update>,
    /// 仅离线精简启动写入；绑定允许转换策略领域状态的检查点。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_source: Option<RestartSource>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RestartSource {
    pub source_run_id: Option<String>,
    pub checkpoint_sha256: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategySelection {
    pub name: String,
    pub config: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessRequest {
    pub request_id: String,
    pub action: ProcessAction,
    pub expected_revision: u64,
    pub expected_run_id: Option<String>,
    pub strategy: Option<StrategySelection>,
    pub gtc: Option<GtcSettings>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProcessAction {
    Start,
    Stop,
    Restart,
}
impl ProcessRequest {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.request_id.is_empty()
                && self.request_id.len() <= 128
                && self
                    .request_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "request_id 无效"
        );
        ensure!(
            self.action != ProcessAction::Stop || (self.strategy.is_none() && self.gtc.is_none()),
            "停止操作不能修改策略"
        );
        if let Some(s) = &self.strategy {
            canonical(&s.name, s.config.clone())?;
        }
        if let Some(gtc) = &self.gtc {
            gtc.validate()?;
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Snapshot {
    pub settings: Settings,
    pub run_id: String,
    pub timestamp_ns: i64,
    pub execution_available: bool,
    pub execution_ready: bool,
    pub healthy: bool,
    pub reason: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MaintenanceRisk {
    pub market_id: String,
    pub expiry_ns: i64,
    pub nonterminal_orders: usize,
    pub has_position: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MaintenanceSnapshot {
    pub state: Snapshot,
    pub next_boundary_ns: Option<i64>,
    pub risks: Vec<MaintenanceRisk>,
    pub unknown_risk: bool,
    pub account_ready: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Reply {
    pub applied: bool,
    pub error: Option<String>,
    pub state: Snapshot,
}
pub fn strategy(name: &str, config: Value) -> Result<StrategyConfig> {
    match name {
        TAKER_IOC_V1 => {
            let c: pm_strategies::TakerIocV1Config = serde_json::from_value(config)?;
            c.validate()?;
            Ok(StrategyConfig::Taker(c))
        }
        TAIL_IOC_V1 => {
            let c: pm_strategies::TailIocV1Config = serde_json::from_value(config)?;
            c.validate()?;
            Ok(StrategyConfig::Tail(c))
        }
        TAIL_V2 => {
            let c: pm_strategies::TailV2Config = serde_json::from_value(config)?;
            c.validate()?;
            Ok(StrategyConfig::TailV2(c))
        }
        SYMMETRIC_MAKER_V1 => {
            let c: pm_strategies::SymmetricMakerV1Config = serde_json::from_value(config)?;
            c.validate()?;
            Ok(StrategyConfig::Maker(c))
        }
        SYMMETRIC_MAKER_V2 => {
            let c: pm_strategies::SymmetricMakerV2Config = serde_json::from_value(config)?;
            c.validate()?;
            Ok(StrategyConfig::MakerV2(c))
        }
        _ => anyhow::bail!("未知策略：{name}"),
    }
}
/// 策略参数目录不携带撮合或费用默认，供控制和研究共同使用。
pub fn strategy_descriptions() -> Result<Vec<Value>> {
    pm_strategies::available_strategies()
        .iter()
        .map(|name| {
            let mut defaults = canonical(name, serde_json::json!({}))?;
            defaults["name"] = serde_json::json!(name);
            let fields: Vec<_> = defaults
                .as_object()
                .context("策略默认参数不是对象")?
                .iter()
                .filter(|(key, _)| key.as_str() != "name")
                .map(|(key, value)| {
                    let kind = if value.is_boolean() {
                        "boolean"
                    } else if value.is_string() {
                        "select"
                    } else {
                        "number"
                    };
                    serde_json::json!({"key":key,"type":kind})
                })
                .collect();
            let label = match *name {
                TAKER_IOC_V1 => "Taker · 普通吃单",
                TAIL_IOC_V1 => "Tail · 高概率吃单",
                TAIL_V2 => "Tail V2 · 概率与价格双重确认",
                SYMMETRIC_MAKER_V1 => "Maker · 对称挂单",
                SYMMETRIC_MAKER_V2 => "Maker V2 · 对称多档挂单",
                _ => name,
            };
            Ok(serde_json::json!({"name":name,"label":label,"defaults":defaults,"fields":fields}))
        })
        .collect()
}

impl Settings {
    pub fn applied_record(&self, kind: &str, run_id: &str, timestamp_ns: i64) -> Result<Value> {
        let mut row = serde_json::to_value(pm_contracts::monitoring::AppliedSettings {
            run_id: run_id.into(),
            instance_id: self.trader_id.clone(),
            timestamp_ns: Some(timestamp_ns),
            parameter_revision: Some(self.revision),
            strategy_name: self.strategy_name.clone(),
            strategy: self.strategy.clone(),
            gtc: self.gtc.as_ref().map(serde_json::to_value).transpose()?,
            submission_enabled: self.order_submission_enabled,
        })?;
        row["schema_version"] = serde_json::json!(1);
        row["kind"] = serde_json::json!(kind);
        if let Some(request) = &self.request {
            row["request_id"] = serde_json::json!(request.request_id);
        }
        Ok(row)
    }
}

pub fn canonical(name: &str, config: Value) -> Result<Value> {
    Ok(match strategy(name, config)? {
        StrategyConfig::Taker(c) => {
            // 研究与缓存序列化省略新增字段的默认值；控制接口仍需完整呈现
            // 已校验的实际配置，并据此允许用户从默认模式热更新。
            let mut value = serde_json::to_value(&c)?;
            value["order_quantity_mode"] = serde_json::to_value(c.order_quantity_mode)?;
            value["min_order_quantity"] = serde_json::to_value(c.min_order_quantity)?;
            value["max_order_quantity"] = serde_json::to_value(c.max_order_quantity)?;
            value["inflight_order_mode"] = serde_json::to_value(c.inflight_order_mode)?;
            value["max_inflight_quantity"] = serde_json::to_value(c.max_inflight_quantity)?;
            value
        }
        StrategyConfig::Tail(c) => serde_json::to_value(c)?,
        StrategyConfig::TailV2(c) => serde_json::to_value(c)?,
        StrategyConfig::Maker(c) => serde_json::to_value(c)?,
        StrategyConfig::MakerV2(c) => {
            // 旧策略文件可省略这些项，控制接口仍需支持从单挂切换到批量开仓。
            let mut value = serde_json::to_value(&c)?;
            value["opening_batch_levels"] = serde_json::to_value(c.opening_batch_levels)?;
            value["max_open_exposure"] = serde_json::to_value(c.max_open_exposure)?;
            value["side_cap"] = serde_json::to_value(c.side_cap)?;
            value
        }
    })
}
impl Settings {
    pub fn candidate(&self, update: &Update, now: i64, execution_available: bool) -> Result<Self> {
        ensure!(
            !update.request_id.is_empty()
                && update.request_id.len() <= 128
                && update
                    .request_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "request_id 无效"
        );
        ensure!(
            update.expected_revision == self.revision,
            "配置版本冲突，请重新读取实际配置"
        );
        ensure!(
            update.strategy_patch.is_some()
                || update.gtc_patch.is_some()
                || update.order_submission_enabled.is_some(),
            "更新为空"
        );
        let mut next = self.clone();
        if let Some(patch) = &update.gtc_patch {
            ensure!(
                patch.cancel_mode.is_some()
                    || patch.cancel_after_ms.is_some()
                    || patch.cancel_retry_interval_ms.is_some(),
                "GTC 更新为空"
            );
            let target = next.gtc.as_mut().context("运行实例尚不支持 GTC 参数控制")?;
            if let Some(value) = patch.cancel_mode {
                target.cancel_mode = value;
            }
            if let Some(value) = patch.cancel_after_ms {
                target.cancel_after_ms = value;
            }
            if let Some(value) = patch.cancel_retry_interval_ms {
                target.cancel_retry_interval_ms = value;
            }
            target.validate()?;
        }
        if let Some(patch) = &update.strategy_patch {
            let fields = patch.as_object().context("strategy_patch 必须是参数对象")?;
            let target = next.strategy.as_object_mut().expect("已校验完整策略配置");
            for (key, value) in fields {
                ensure!(target.contains_key(key), "参数 {key} 不允许热更新");
                target.insert(key.clone(), value.clone());
            }
            next.strategy = canonical(&self.strategy_name, next.strategy)?;
        }
        if let Some(enabled) = update.order_submission_enabled {
            ensure!(
                !enabled || execution_available,
                "当前为纯信号运行，未装配执行客户端，不能开启真实交易"
            );
            next.order_submission_enabled = enabled;
        }
        next.revision = self.revision.checked_add(1).context("配置版本溢出")?;
        next.applied_at_ns = now;
        next.request = Some(update.clone());
        Ok(next)
    }
}

pub fn latest(root: &Path) -> Result<Option<Settings>> {
    if !root.exists() {
        return Ok(None);
    }
    let mut files = fs::read_dir(root)?
        .map(|p| p.map(|p| p.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    files.retain(|p| {
        p.file_name().and_then(|s| s.to_str()).is_some_and(|s| {
            s.len() == 25 && s.ends_with(".json") && s[..20].bytes().all(|b| b.is_ascii_digit())
        })
    });
    files.sort();
    let Some(path) = files.last() else {
        return Ok(None);
    };
    let mut saved: Settings = serde_json::from_slice(&fs::read(path)?)?;
    ensure!(saved.schema_version == 1, "未知控制配置版本");
    // 旧版本未包含后来新增的字段；在读取边界补齐默认配置，不改写原文件。
    saved.strategy = canonical(&saved.strategy_name, saved.strategy)?;
    if let Some(gtc) = &saved.gtc {
        gtc.validate()?;
    }
    Ok(Some(saved))
}
pub fn save(root: &Path, value: &Settings) -> Result<()> {
    fs::create_dir_all(root)?;
    let target = root.join(format!("{:020}.json", value.revision));
    ensure!(!target.exists(), "配置版本已存在");
    let temporary = root.join(format!("{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| -> Result<()> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        serde_json::to_writer(&mut file, value)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, &target)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}
pub fn token(path: &Path) -> Result<String> {
    let token = fs::read_to_string(path).context("读取内部控制 token 失败")?;
    let token = token.trim();
    ensure!(
        token.len() >= 32 && token.len() <= 256 && token.bytes().all(|b| b.is_ascii_hexdigit()),
        "内部控制 token 无效"
    );
    Ok(token.into())
}
pub fn create_token(path: &Path) -> Result<()> {
    if path.exists() {
        token(path)?;
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    write!(
        file,
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )?;
    file.sync_all()?;
    Ok(())
}
