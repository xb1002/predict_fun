//! 成组发布 journal、账户基线与退休屏障；原件和候选分别离线恢复。
use super::{
    account::{Account, integer, terminal},
    execution_state::{
        PredictExecutionState, PredictRecoveryRecord, PredictStateIdentity, active_directory,
    },
    settlement::{Entry, Phase},
};
use crate::{
    config::RuntimeConfig,
    state::compaction::{copy_logical, private_directory, write_json},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::Write,
    path::{Path, PathBuf},
};

const FILES: [&str; 4] = [
    "execution-recovery.jsonl",
    "predict-account-baseline.json",
    "approval-transactions.jsonl",
    "retired-orders.json",
];

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct RetiredOrder {
    pub client_order_id: String,
    pub order_hash: String,
    pub market_id: String,
    pub token_id: String,
    pub side: pm_contracts::OrderSide,
    pub order_id: Option<String>,
    pub gross: String,
    pub net: String,
    pub settlements: BTreeMap<String, Entry>,
}
impl RetiredOrder {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            !self.client_order_id.is_empty()
                && self.order_hash.parse::<alloy_primitives::B256>().is_ok(),
            "Predict retired identity invalid"
        );
        integer(&self.token_id)?;
        integer(&self.gross)?;
        integer(&self.net)?;
        ensure!(
            self.settlements
                .values()
                .all(|e| e.phase != Phase::Provisional),
            "Predict retired provisional settlement"
        );
        let mut gross = alloy_primitives::U256::ZERO;
        let mut net = gross;
        for e in self.settlements.values() {
            if e.phase == Phase::Confirmed {
                let fact = e
                    .fact
                    .as_ref()
                    .context("Predict retired confirmed facts missing")?;
                let fee = e
                    .actual_fee
                    .context("Predict retired confirmed fee missing")?;
                ensure!(
                    super::fills::normalize_fill(self.side, fact.gross, fee)?.net_outcome_shares
                        == e.net,
                    "Predict retired net/fee conflict"
                );
                gross = gross
                    .checked_add(fact.gross)
                    .context("Predict retired gross overflow")?;
                net = net
                    .checked_add(e.net)
                    .context("Predict retired net overflow")?;
            } else {
                ensure!(e.net.is_zero(), "Predict retired failed net invalid");
            }
        }
        ensure!(
            gross == integer(&self.gross)? && net == integer(&self.net)?,
            "Predict retired incomplete settlement coverage"
        );
        Ok(())
    }
    fn of(r: &PredictRecoveryRecord) -> Result<Self> {
        let d = r.details.as_ref().context("退休订单缺少详情")?;
        let retired = Self {
            client_order_id: r.client_order_id.clone(),
            order_hash: r.order_hash.clone().context("退休订单缺少hash")?,
            market_id: d.intent.market_id.clone(),
            token_id: d.token_id.clone(),
            side: d.intent.side,
            order_id: d.order_id.clone(),
            gross: d.filled_wei.clone(),
            net: super::account::net_filled(d)?.to_string(),
            settlements: d.settlements.clone(),
        };
        retired.validate()?;
        Ok(retired)
    }
    pub(crate) fn check_record(&self, r: &PredictRecoveryRecord) -> Result<()> {
        ensure!(
            r.client_order_id == self.client_order_id
                && r.order_hash.as_ref() == Some(&self.order_hash),
            "Predict retired identity conflict"
        );
        if let Some(d) = &r.details {
            ensure!(
                d.token_id == self.token_id
                    && d.intent.side == self.side
                    && d.intent.market_id == self.market_id
                    && integer(&d.filled_wei)? <= integer(&self.gross)?,
                "Predict retired cumulative conflict"
            );
            for (id, e) in &d.settlements {
                let old = self
                    .settlements
                    .get(id)
                    .context("Predict retired unknown settlement")?;
                check_entry(old, e.phase, e.fact.as_ref(), e.actual_fee)?;
            }
            ensure!(
                d.applied_settlement_ids
                    .iter()
                    .all(|id| self.settlements.contains_key(id)),
                "Predict retired coverage conflict"
            );
        }
        Ok(())
    }
}
pub(crate) fn check_entry(
    old: &Entry,
    phase: Phase,
    fact: Option<&super::settlement::Fact>,
    fee: Option<super::fills::FillFee>,
) -> Result<()> {
    ensure!(
        fact.is_none_or(|f| Some(f) == old.fact.as_ref()),
        "Predict retired fill facts conflict"
    );
    if phase == Phase::Provisional {
        return Ok(());
    }
    ensure!(
        phase == old.phase && (phase != Phase::Confirmed || old.actual_fee == fee),
        "Predict retired fee/finality conflict; reconciliation required"
    );
    Ok(())
}
pub(crate) fn retired_event(
    state: &PredictExecutionState,
    event: &super::account_stream::WalletEvent,
) -> Result<bool> {
    let Some(hash) = event.data["orderHash"].as_str() else {
        return Ok(false);
    };
    let Some(old) = state.id_by_hash(hash).and_then(|id| state.retired.get(&id)) else {
        return Ok(false);
    };
    if let Some(fill) = event.execution()? {
        ensure!(
            fill.side == old.side && old.order_id.as_deref().is_none_or(|id| id == fill.order_id),
            "Predict retired event identity conflict"
        );
        let entry = old
            .settlements
            .get(&fill.settlement_id)
            .context("Predict retired new settlement; reconciliation required")?;
        check_entry(entry, fill.phase, fill.fact.as_ref(), fill.fee)?;
    } else {
        use super::account_stream::WalletEventKind::*;
        ensure!(
            matches!(
                event.kind,
                OrderAccepted | OrderNotAccepted | OrderExpired | OrderCancelled
            ),
            "Predict retired unverified event"
        );
    }
    Ok(true)
}

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Result<Self> {
        let p = std::env::temp_dir().join(format!(
            "predict-maintenance-{}",
            nautilus_core::UUID4::new()
        ));
        private_directory(&p)?;
        Ok(Self(p))
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Serialize)]
pub struct Report {
    pub venue: &'static str,
    pub source: PathBuf,
    pub before_records: usize,
    pub after_records: usize,
    pub journal_rows: usize,
    pub retired_orders: usize,
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub elapsed_ms: u128,
    pub retained: BTreeMap<String, String>,
    pub exact_recovery_equivalent: bool,
    pub recovered: Value,
    pub limitation: &'static str,
}
struct Candidate {
    files: BTreeMap<String, Vec<u8>>,
    report: Report,
}

fn config_locks(config: &RuntimeConfig) -> Result<Vec<std::fs::File>> {
    let mut roots = vec![config.state_dir.as_ref().context("缺少stateDir")?.clone()];
    if config.predict_execution.enabled {
        roots.push(
            config
                .predict_execution
                .state_dir
                .as_ref()
                .context("缺少Predict stateDir")?
                .clone(),
        );
    }
    roots.sort();
    roots.dedup();
    roots
        .iter()
        .map(|root| {
            ensure!(
                root.join(".runtime.lock").is_file(),
                "缺少已有实例锁，禁止初始化维护目录"
            );
            crate::state::lock(root)
        })
        .collect()
}
fn lines<T: Serialize>(items: impl Iterator<Item = T>) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    for r in items {
        serde_json::to_writer(&mut bytes, &r)?;
        bytes.push(b'\n');
    }
    Ok(bytes)
}
fn snapshot(
    root: &Path,
    identity: &PredictStateIdentity,
) -> Result<(Value, PredictExecutionState)> {
    let state = PredictExecutionState::open(root, identity)?;
    let mut account = Account::default();
    account.restore_baseline(&state)?;
    let mut value = json!({"account":account.baseline(&state, false)?,"available_bits":account.free_collateral.to_bits(),"query_after_ms":account.matches_after_ms(&state),"transactions":state.transactions()});
    canonical_sets(&mut value);
    Ok((value, state))
}
fn canonical_sets(value: &mut Value) {
    if let Some(object) = value.as_object_mut() {
        for (key, child) in object {
            if matches!(
                key.as_str(),
                "confirmed_ids" | "covered_settlements" | "external_failed"
            ) {
                if let Some(set) = child.as_array_mut() {
                    set.sort_by_key(Value::to_string);
                }
            }
            if key == "external_signals" {
                if let Some(signals) = child.as_object_mut() {
                    for set in signals.values_mut().filter_map(Value::as_array_mut) {
                        set.sort_by_key(Value::to_string);
                    }
                }
            }
            canonical_sets(child);
        }
    }
}
fn candidate(config: &RuntimeConfig, retain: u64, labels: Option<&Path>) -> Result<Candidate> {
    ensure!(
        retain > 0 && retain <= i64::MAX as u64 / 1_000_000_000,
        "无效保留窗口"
    );
    let timer = std::time::Instant::now();
    let runtime = config.state_dir.as_ref().context("缺少stateDir")?;
    if !config.predict_execution.enabled {
        return Ok(Candidate {
            files: BTreeMap::new(),
            report: Report {
                venue: "predict",
                source: runtime.clone(),
                before_records: 0,
                after_records: 0,
                journal_rows: 0,
                retired_orders: 0,
                input_bytes: 0,
                output_bytes: 0,
                elapsed_ms: timer.elapsed().as_millis(),
                retained: BTreeMap::new(),
                exact_recovery_equivalent: true,
                recovered: json!({"mode":"observation","account":"unavailable"}),
                limitation: "观察实例无执行账户文件；只验证并重启，不触碰其他执行目录",
            },
        });
    }
    let root = config
        .predict_execution
        .state_dir
        .as_ref()
        .context("缺少Predict stateDir")?;
    let active = active_directory(root)?;
    let identity: PredictStateIdentity =
        serde_json::from_slice(&std::fs::read(root.join("predict-execution.json"))?)?;
    ensure!(
        identity.trader_id == config.trader_id
            && identity.chain_id == config.predict_execution.network.chain_id(),
        "维护钱包/网络/实例身份冲突"
    );
    ensure!(
        config
            .predict_execution
            .wallet_address
            .as_ref()
            .is_none_or(|w| w.eq_ignore_ascii_case(&identity.wallet_address))
            && config
                .predict_execution
                .predict_account
                .as_ref()
                .is_none_or(|w| w.eq_ignore_ascii_case(&identity.maker_address)),
        "维护配置钱包身份冲突"
    );
    let scratch = Scratch::new()?;
    let original = scratch.0.join("original");
    let staged = scratch.0.join("candidate");
    private_directory(&original)?;
    private_directory(&staged)?;
    for dir in [&original, &staged] {
        copy_logical(
            &root.join("predict-execution.json"),
            &dir.join("predict-execution.json"),
        )?;
    }
    let mut files = BTreeMap::new();
    let mut input_bytes = 0;
    // 原件按热基线引用恢复；候选由 snapshot 重新物化，仍是独立的四文件代。
    for name in super::account::history::FILES {
        let path = active.join(name);
        if path.try_exists()? {
            input_bytes += path.metadata()?.len();
            copy_logical(&path, &original.join(name))?;
        }
    }
    for name in FILES {
        let path = active.join(name);
        if path.exists() {
            let b = std::fs::read(path)?;
            input_bytes += b.len() as u64;
            std::fs::write(original.join(name), &b)?;
            files.insert(name.into(), b);
        }
    }
    let journal_rows = files
        .get("execution-recovery.jsonl")
        .map_or(0, |b: &Vec<u8>| {
            b.split(|b| *b == b'\n').filter(|l| !l.is_empty()).count()
        });
    let (mut expected, state) = snapshot(&original, &identity)?;
    let mut baseline = expected["account"].clone();
    let mut records = state.records().clone();
    let before = records.len();
    let mut retired = state.retired.clone();
    let old_retired = retired.len();
    let labels: Value = labels
        .map(|p| Ok::<Value, anyhow::Error>(serde_json::from_slice(&std::fs::read(p)?)?))
        .transpose()?
        .unwrap_or(json!({}));
    let cutoff = baseline["timestamp_ns"]
        .as_i64()
        .context("基线时间缺失")?
        .saturating_sub(retain as i64 * 1_000_000_000);
    let mut retained = BTreeMap::new();
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (id, r) in &records {
        if let Some(d) = &r.details {
            groups
                .entry(d.intent.market_id.clone())
                .or_default()
                .push(id.clone());
        } else {
            retained.insert(id.clone(), "缺少市场详情".into());
        }
    }
    for (market, ids) in groups {
        let proofs: Vec<_> = labels
            .as_object()
            .into_iter()
            .flat_map(|m| m.values())
            .filter(|l| {
                l["definition"]["identity"]["native_market_id"] == market
                    && l["definition"]["identity"]["venue"] == "predict"
            })
            .collect();
        let mut reason = "缺少匹配的正式结算证据";
        let verified = (|| -> Result<bool> {
            ensure!(proofs.len() == 1, "正式结算标签缺失或冲突");
            let p = proofs[0];
            let d: pm_contracts::auxiliary::MarketDefinition =
                serde_json::from_value(p["definition"].clone())?;
            let evidence: pm_live_evaluation::settlement::predict::Evidence =
                serde_json::from_value(p["evidence"].clone())?;
            let settlement = serde_json::from_value(p["settlement"].clone())?;
            evidence.validate(&d, &settlement)?;
            ensure!(
                d.chain_id == identity.chain_id
                    && d.expiry_ns < cutoff
                    && settlement.confirmed_at_ns < cutoff,
                "市场未到保留边界"
            );
            for id in &ids {
                let r = &records[id];
                let detail = r.details.as_ref().unwrap();
                ensure!(
                    r.updated_at_ns < cutoff
                        && terminal(r.status)
                        && !detail.pending_cancel
                        && !detail.needs_verification(state.session_id)
                        && detail
                            .settlements
                            .values()
                            .all(|e| e.phase != Phase::Provisional),
                    "存在未决风险或窗口内更新"
                );
                ensure!(
                    d.outcomes
                        .iter()
                        .any(|o| o.token_id.as_ref() == Some(&detail.token_id)),
                    "结算token身份冲突"
                );
                let hash = r.order_hash.as_ref().context("缺少hash")?;
                ensure!(
                    baseline["unresolved_orders"].get(hash).is_none()
                        && baseline["external_signals"].get(hash).is_none(),
                    "补查或外部风险未闭合"
                );
                ensure!(
                    !baseline["last_inventory_adjustment"]
                        .to_string()
                        .contains(hash)
                        && !baseline["external_failed"].to_string().contains(hash),
                    "外部coverage仍引用订单"
                );
                ensure!(
                    detail.applied_settlement_ids.iter().all(|id| detail
                        .settlements
                        .get(id)
                        .is_some_and(|e| e.phase == Phase::Confirmed)),
                    "旧格式覆盖无法证明"
                );
                RetiredOrder::of(r)?;
            }
            Ok(true)
        })();
        if let Err(e) = &verified {
            reason = if e.to_string().contains("边界") {
                "窗口内/尚未结算"
            } else {
                "身份、费用、外部覆盖或补查风险未闭合"
            };
        }
        if matches!(verified, Ok(true)) {
            for id in ids {
                let r = records.remove(&id).unwrap();
                let barrier = RetiredOrder::of(&r)?;
                baseline["orders"]
                    .as_object_mut()
                    .context("基线orders缺失")?
                    .remove(&id);
                if let Some(orders) = baseline["observed_orders"].as_object_mut() {
                    orders.remove(&barrier.order_hash.to_ascii_lowercase());
                }
                retired.insert(id, barrier);
            }
        } else {
            retained.insert(market, reason.into());
        }
    }
    expected["account"] = baseline.clone();
    files.insert("execution-recovery.jsonl".into(), lines(records.values())?);
    files.insert(
        "approval-transactions.jsonl".into(),
        lines(state.transactions().values())?,
    );
    files.insert(
        "predict-account-baseline.json".into(),
        serde_json::to_vec(&baseline)?,
    );
    files.insert("retired-orders.json".into(), serde_json::to_vec(&retired)?);
    for (name, bytes) in &files {
        std::fs::write(staged.join(name), bytes)?;
    }
    let (restored, check) = snapshot(&staged, &identity)?;
    ensure!(
        restored == expected
            && check.records() == &records
            && check.transactions() == state.transactions(),
        "Predict精简精确恢复不等价"
    );
    let output_bytes = files.values().map(|b| b.len() as u64).sum();
    Ok(Candidate {
        files,
        report: Report {
            venue: "predict",
            source: active,
            before_records: before,
            after_records: records.len(),
            journal_rows,
            retired_orders: retired.len() - old_retired,
            input_bytes,
            output_bytes,
            elapsed_ms: timer.elapsed().as_millis(),
            retained,
            exact_recovery_equivalent: true,
            recovered: restored,
            limitation: "重复版本折叠仅减少磁盘重放；热对象仅按正式证据风险闭包退休，未测量长期内存",
        },
    })
}

pub fn preview(config: &RuntimeConfig, retain: u64, labels: Option<&Path>) -> Result<Report> {
    let _locks = config_locks(config)?;
    Ok(candidate(config, retain, labels)?.report)
}

pub fn publish(
    config: &RuntimeConfig,
    retain: u64,
    labels: Option<&Path>,
    run: &str,
    backup_root: &Path,
) -> Result<Value> {
    let _locks = config_locks(config)?;
    let receipt = super::maintenance::stop_receipt(config, run)?;
    let candidate = candidate(config, retain, labels)?;
    let runtime = config.state_dir.as_ref().context("缺少stateDir")?;
    std::fs::create_dir_all(backup_root)?;
    let backup_root = backup_root.canonicalize()?;
    for source in [
        config.state_dir.as_ref(),
        config.log_dir.as_ref(),
        config.predict_execution.state_dir.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        if source.exists() {
            ensure!(
                !backup_root.starts_with(source.canonicalize()?),
                "维护备份不能位于恢复或监控目录内"
            );
        }
    }
    let name = format!("g-{}", nautilus_core::UUID4::new());
    let backup = backup_root.join(&name);
    private_directory(&backup)?;
    if let Some(root) = &config.predict_execution.state_dir {
        if config.predict_execution.enabled {
            let active = active_directory(root)?;
            for file in FILES
                .into_iter()
                .chain(super::account::history::FILES)
                .chain(["predict-execution.json", "predict-current.json"])
            {
                let source = if matches!(file, "predict-execution.json" | "predict-current.json") {
                    root.join(file)
                } else {
                    active.join(file)
                };
                if source.exists() {
                    copy_logical(&source, &backup.join(file))?;
                }
            }
        }
    }
    write_json(&backup.join("normal-stop.json"), &receipt)?;
    write_json(&backup.join("report.json"), &candidate.report)?;
    if let Some(labels) = labels {
        copy_logical(labels, &backup.join("settlements.json"))?;
    }
    // 控制版本和观察实例标记也属于恢复证据；不把它们迁入执行代。
    if runtime.join("control").exists() {
        for path in pm_archive::files::walk(&runtime.join("control"))?
            .into_iter()
            .filter(|p| p.is_file())
        {
            let target = backup
                .join("control")
                .join(path.strip_prefix(runtime.join("control"))?);
            std::fs::create_dir_all(target.parent().unwrap())?;
            copy_logical(&path, &target)?;
        }
    }
    for file in ["predict-observation.json", "predict-normal-stop.json"] {
        if runtime.join(file).exists() {
            copy_logical(&runtime.join(file), &backup.join(file))?;
        }
    }
    if !candidate.files.is_empty() {
        pm_archive::files::sync_parent(&backup.join("report.json"))?;
        pm_archive::files::sync_parent(&backup)?;
        let root = config.predict_execution.state_dir.as_ref().unwrap();
        std::fs::create_dir_all(root.join("generations"))?;
        let generation = root.join("generations").join(&name);
        private_directory(&generation)?;
        for (file, bytes) in &candidate.files {
            let mut output = crate::state::compaction::private_file(&generation.join(file))?;
            output.write_all(bytes)?;
            output.sync_all()?;
        }
        pm_archive::files::sync_parent(&generation.join("execution-recovery.jsonl"))?;
        pm_archive::files::sync_parent(&generation)?;
        let identity: PredictStateIdentity =
            serde_json::from_slice(&std::fs::read(root.join("predict-execution.json"))?)?;
        let verify = Scratch::new()?;
        copy_logical(
            &root.join("predict-execution.json"),
            &verify.0.join("predict-execution.json"),
        )?;
        for file in FILES {
            copy_logical(&generation.join(file), &verify.0.join(file))?;
        }
        let (restored, _) = snapshot(&verify.0, &identity)?;
        ensure!(
            restored == candidate.report.recovered,
            "Predict提交前重读不等价"
        );
        let manifest = json!({"schema_version":1,"generation":name,"identity_sha256":pm_archive::files::sha256_file(&root.join("predict-execution.json"))?,"required_files":FILES});
        write_json(&backup.join("manifest.json"), &manifest)?;
        pm_archive::files::atomic_write(
            &root.join("predict-current.json"),
            &serde_json::to_vec(&manifest)?,
            true,
        )?;
    }
    Ok(
        json!({"backup":backup,"report":candidate.report,"rollback":"启动后禁止覆盖旧代；仅从最新已提交代恢复"}),
    )
}

#[cfg(test)]
#[path = "compaction_tests.rs"]
mod tests;
