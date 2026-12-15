//! 离线精简启动：提交控制版本后，进程启动采用该版本选择策略。
use crate::{config::RuntimeConfig, state};
use anyhow::{Context, Result, ensure};
use pm_control::{ProcessRequest, RestartSource, Settings};
use std::path::Path;

pub fn settings(config: &mut RuntimeConfig) -> Result<Settings> {
    if let Some(saved) = crate::control::restore(config)? {
        return Ok(saved);
    }
    Ok(Settings {
        schema_version: 1,
        revision: 0,
        trader_id: config.trader_id.clone(),
        symbol: config.symbol.clone(),
        strategy_name: config.strategy_name.clone(),
        strategy: pm_control::canonical(&config.strategy_name, config.strategy.clone())?,
        gtc: Some(pm_control::GtcSettings {
            cancel_mode: config.gtc_cancel_mode,
            cancel_after_ms: config.gtc_cancel_after_ms,
            cancel_retry_interval_ms: config.gtc_cancel_retry_interval_ms,
        }),
        order_submission_enabled: config.order_submission_enabled,
        applied_at_ns: 0,
        request: None,
        restart_source: None,
    })
}

pub fn prepare(
    config: &mut RuntimeConfig,
    request: &ProcessRequest,
    check_only: bool,
    retain: u64,
    labels: Option<&Path>,
    backup: &Path,
) -> Result<Settings> {
    request.validate()?;
    let current = settings(config)?;
    ensure!(
        current.revision == request.expected_revision,
        "配置版本冲突，请重新读取实际配置"
    );
    let mut target = config.clone();
    if let Some(selection) = &request.strategy {
        target.strategy_name = selection.name.clone();
        target.strategy = pm_control::canonical(&selection.name, selection.config.clone())?;
    }
    target.order_submission_enabled = false;
    if let Some(gtc) = &request.gtc {
        target.gtc_cancel_mode = gtc.cancel_mode;
        target.gtc_cancel_after_ms = gtc.cancel_after_ms;
        target.gtc_cancel_retry_interval_ms = gtc.cancel_retry_interval_ms;
    }
    target.validate_venue(false)?;
    if check_only {
        return Ok(current);
    }
    ensure!(
        !current.order_submission_enabled,
        "精简启动前必须暂停新发单"
    );
    let root = config.state_dir.as_ref().context("精简启动需要 stateDir")?;
    let receipt_path = root.join("predict-normal-stop.json");
    let source_run = if receipt_path.exists() {
        let value: serde_json::Value = serde_json::from_slice(&std::fs::read(&receipt_path)?)?;
        Some(
            value["run_id"]
                .as_str()
                .context("停机凭证缺少 run_id")?
                .to_owned(),
        )
    } else {
        None
    };
    if let Some(expected) = &request.expected_run_id {
        ensure!(source_run.as_ref() == Some(expected), "停机 run_id 已变化");
    }
    let already_prepared = current
        .restart_source
        .as_ref()
        .is_some_and(|s| s.source_run_id == source_run);
    if let Some(run) = &source_run {
        if !already_prepared {
            crate::venue::predict::compaction::publish(config, retain, labels, run, backup)?;
        }
    } else {
        // 无正常停机凭证只允许未运行过的空实例，不把异常退出当作首启。
        if root.exists() {
            ensure!(
                std::fs::read_dir(root)?.all(|e| e.is_ok_and(|e| matches!(
                    e.file_name().to_str(),
                    Some(".runtime.lock" | "control")
                ))),
                "已有运行历史但缺少正常停机凭证，禁止自动精简启动"
            );
        }
    };
    let _lock = state::lock(root)?;
    let latest = pm_control::latest(&root.join("control"))?;
    ensure!(
        latest.as_ref().map_or(0, |s| s.revision) == current.revision,
        "精简期间控制版本已变化"
    );
    let digest = None;
    let next = Settings {
        revision: current.revision.checked_add(1).context("配置版本溢出")?,
        strategy_name: target.strategy_name.clone(),
        strategy: pm_control::canonical(&target.strategy_name, target.strategy.clone())?,
        gtc: request.gtc.clone().or(current.gtc.clone()),
        order_submission_enabled: false,
        applied_at_ns: pm_market_data::time::now_ns(),
        request: Some(pm_control::Update {
            request_id: request.request_id.clone(),
            expected_revision: current.revision,
            strategy_patch: None,
            gtc_patch: None,
            order_submission_enabled: Some(false),
        }),
        restart_source: Some(RestartSource {
            source_run_id: source_run,
            checkpoint_sha256: digest,
        }),
        ..current
    };
    pm_control::save(&root.join("control"), &next)?;
    Ok(next)
}
