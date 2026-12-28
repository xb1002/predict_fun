//! Predict 的停机证明与离线维护；不连接执行账户。
use super::session::Session;
use crate::config::RuntimeConfig;
use anyhow::{Context, Result, ensure};
use pm_contracts::monitoring::Feature;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Serialize, Deserialize)]
pub struct StopReceipt {
    pub schema_version: u32,
    pub run_id: String,
    pub instance: pm_contracts::auxiliary::InstanceDescription,
    pub files: BTreeMap<String, Option<String>>,
}

pub(crate) fn begin(config: &RuntimeConfig) -> Result<()> {
    if let Some(root) = &config.state_dir {
        let path = root.join("predict-normal-stop.json");
        if path.exists() {
            std::fs::remove_file(&path)?;
            pm_archive::files::sync_parent(&path)?;
        }
    }
    Ok(())
}

fn tracked(config: &RuntimeConfig) -> Result<BTreeMap<String, PathBuf>> {
    let mut paths = BTreeMap::new();
    if let Some(root) = &config.state_dir {
        paths.insert(
            "runtime/identity".into(),
            root.join("predict-observation.json"),
        );
        if root.join("control").exists() {
            for p in pm_archive::files::walk(&root.join("control"))? {
                if p.is_file() {
                    paths.insert(
                        format!("runtime/control/{}", p.strip_prefix(root)?.display()),
                        p,
                    );
                }
            }
        }
    }
    if config.predict_execution.enabled {
        let root = config
            .predict_execution
            .state_dir
            .as_ref()
            .context("缺少Predict执行状态路径")?;
        let active = super::execution_state::active_directory(root)?;
        for name in ["predict-execution.json", "predict-current.json"] {
            paths.insert(format!("execution/{name}"), root.join(name));
        }
        for name in [
            "execution-recovery.jsonl",
            "predict-account-baseline.json",
            "approval-transactions.jsonl",
            "retired-orders.json",
        ] {
            paths.insert(format!("active/{name}"), active.join(name));
        }
        for name in super::account::history::FILES {
            let path = active.join(name);
            if path.try_exists()? {
                paths.insert(format!("active/{name}"), path);
            }
        }
    }
    Ok(paths)
}

fn digests(config: &RuntimeConfig) -> Result<BTreeMap<String, Option<String>>> {
    tracked(config)?
        .into_iter()
        .map(|(k, p)| {
            Ok((
                k,
                if p.exists() {
                    Some(pm_archive::files::sha256_file(&p)?)
                } else {
                    None
                },
            ))
        })
        .collect()
}

pub(crate) fn stopped(
    config: &RuntimeConfig,
    run: &str,
    execution: Option<&Session>,
) -> Result<()> {
    let Some(root) = &config.state_dir else {
        return Ok(());
    };
    ensure!(
        !config.predict_execution.enabled
            || config.predict_execution.dry_run
            || execution.is_some(),
        "Predict execution session missing at shutdown"
    );
    if let Some(session) = execution {
        session.assembly.state.check_journal()?;
        ensure!(
            !session.assembly.state.checkpoint_outstanding(),
            "Predict账户快照仍在发布，禁止生成正常停机证明"
        );
        ensure!(
            session.account.baseline_verified
                && session.account.ready
                && !session.account.reconciliation_frozen
                && !session.account.projection_invalid
                && session.account.external_orders == 0
                && session.account.external_signals.is_empty(),
            "Predict账户或外部风险未核实，禁止生成正常停机证明"
        );
        ensure!(
            !session
                .assembly
                .state
                .records()
                .values()
                .any(|r| !super::account::terminal(r.status)
                    || r.details.as_ref().is_some_and(|d| d.pending_cancel
                        || d.settlements
                            .values()
                            .any(|e| e.phase == super::settlement::Phase::Provisional))),
            "Predict停止仍有未决订单/费用，禁止生成正常停机证明"
        );
        ensure!(
            !session
                .assembly
                .state
                .transactions()
                .values()
                .any(|t| !matches!(
                    t.status,
                    super::execution_state::TransactionStatus::Confirmed
                        | super::execution_state::TransactionStatus::Failed
                )),
            "Predict停止仍有未决授权"
        );
    }
    let receipt = StopReceipt {
        schema_version: 1,
        run_id: run.into(),
        instance: crate::auxiliary::describe(config)?,
        files: digests(config)?,
    };
    Ok(pm_archive::files::atomic_write(
        &root.join("predict-normal-stop.json"),
        &serde_json::to_vec(&receipt)?,
        true,
    )?)
}

pub fn stop_receipt(config: &RuntimeConfig, run: &str) -> Result<StopReceipt> {
    let root = config.state_dir.as_ref().context("缺少stateDir")?;
    let receipt: StopReceipt = serde_json::from_slice(
        &std::fs::read(root.join("predict-normal-stop.json")).context("缺少Predict正常停机证明")?,
    )?;
    // 升级可新增控制台策略选项，旧选项和其他实例字段仍须逐项匹配。
    let mut current = crate::auxiliary::describe(config)?;
    if let Some(old) = receipt
        .instance
        .monitoring
        .features
        .get(&Feature::RuntimeControl)
        && let Some(now) = current
            .monitoring
            .features
            .get_mut(&Feature::RuntimeControl)
    {
        now.strategies.retain(|s| old.strategies.contains(s));
    }
    ensure!(
        receipt.schema_version == 1 && receipt.run_id == run && receipt.instance == current,
        "Predict停机实例/运行身份冲突"
    );
    ensure!(
        receipt.files == digests(config)?,
        "Predict停机后状态已变化或部分写盘"
    );
    Ok(receipt)
}
