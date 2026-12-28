mod journal_sync;
use journal_sync::JournalSync;

use crate::telemetry;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

pub(crate) fn active_directory(root: &Path) -> Result<std::path::PathBuf> {
    let pointer = root.join("predict-current.json");
    if !pointer.exists() {
        return Ok(root.into());
    }
    let manifest: serde_json::Value = serde_json::from_slice(&fs::read(pointer)?)?;
    ensure!(
        manifest["schema_version"] == 1,
        "Predict generation version invalid"
    );
    let name = manifest["generation"]
        .as_str()
        .context("Predict generation missing")?;
    ensure!(
        !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "Predict generation path invalid"
    );
    let path = root.join("generations").join(name);
    ensure!(path.is_dir(), "Predict committed generation missing");
    ensure!(
        manifest["identity_sha256"].as_str()
            == Some(pm_archive::files::sha256_file(&root.join("predict-execution.json"))?.as_str()),
        "Predict generation identity digest mismatch"
    );
    let required = [
        "execution-recovery.jsonl",
        "predict-account-baseline.json",
        "approval-transactions.jsonl",
        "retired-orders.json",
    ];
    ensure!(
        manifest["required_files"] == serde_json::json!(required)
            && required.iter().all(|file| path.join(file).is_file()),
        "Predict committed generation incomplete"
    );
    Ok(path)
}

// 订单哈希只增不删，异步对账按需查表，应用快照前仍必须核对 revision。
#[derive(Clone)]
pub(super) struct KnownOrders(Arc<RwLock<HashMap<String, String>>>);

impl KnownOrders {
    pub(super) fn contains(&self, hash: &str) -> bool {
        self.0
            .read()
            .expect("Predict hash index")
            .contains_key(hash)
    }
}

pub(super) type MarketTokens = BTreeMap<String, [Option<String>; 2]>;
pub struct PredictExecutionState {
    pub(crate) session_id: i64,
    // 后台同步结束后才能释放目录锁。
    background: Option<JournalSync>,
    checkpoint: Option<super::account::history::Writer>,
    checkpoint_failed: bool,
    _lock: File,
    chain_id: u64,
    journal: std::path::PathBuf,
    pub(super) sync_on_terminal: bool,
    pending_journal: Option<(File, Instant)>,
    #[cfg(test)]
    pub(crate) journal_syncs: usize,
    records: BTreeMap<String, PredictRecoveryRecord>,
    pub(super) by_hash: KnownOrders,
    pub(super) market_tokens: Arc<MarketTokens>,
    pub(super) token_markets: BTreeMap<String, Vec<String>>,
    // 已归档市场的最近活动和成交切片一同冻结，变化时先移回此处。
    pub(super) market_activity: BTreeMap<String, i64>,
    active: BTreeSet<String>,
    with_fills: BTreeMap<String, BTreeSet<String>>,
    pub(super) permission_revision: u64,
    permission_changes: VecDeque<String>,
    pub(super) gap_checks: BTreeSet<String>,
    pub(super) retired_fills: Vec<String>,
    pub(super) retired_tokens: BTreeMap<String, u64>,
    write_failed: bool,
    baseline: super::account::history::Cache,
    pub(super) archived_markets: Arc<super::account::history::Markets>,
    pub(super) archive_cutoff: i64,
    pub(super) archive_proof: Option<Arc<super::inventory::InventoryAdjustment>>,
    transactions: BTreeMap<String, ChainRecord>,
    audit_records: Option<Vec<PredictRecoveryRecord>>,
    pub(crate) retired: BTreeMap<String, super::compaction::RetiredOrder>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PredictStateIdentity {
    pub schema_version: u8,
    #[serde(default)]
    pub wallet_mode: super::execution_config::PredictWalletMode,
    pub chain_id: u64,
    pub wallet_address: String,
    pub maker_address: String,
    pub trader_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PredictRecoveryRecord {
    pub schema_version: u8,
    pub updated_at_ns: i64,
    pub client_order_id: String,
    pub order_hash: Option<String>,
    pub status: RecoveryStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<OrderDetails>,
}

impl PredictRecoveryRecord {
    pub(super) fn needs_match_recovery(&self, session: i64) -> bool {
        self.details.as_ref().is_some_and(|d| {
            d.applied_settlement_ids.is_empty()
                && super::account::integer(&d.filled_wei).is_ok_and(|filled| !filled.is_zero())
        }) || self.pending_evidence(session)
    }

    pub(super) fn has_settlements(&self) -> bool {
        self.details
            .as_ref()
            .is_some_and(|d| !d.settlements.is_empty())
    }

    fn has_fills(&self) -> bool {
        self.details.as_ref().is_some_and(|d| {
            !d.settlements.is_empty()
                || !d.applied_settlement_ids.is_empty()
                || d.filled_wei != "0"
                || !matches!(d.net_filled_wei.as_str(), "" | "0")
        })
    }

    // 断流后还要核对拒单、过期单和缺字段的旧记录，已干净撤掉的零成交订单除外。
    fn check_after_gap(&self) -> bool {
        self.order_hash.is_some()
            && super::account::terminal(self.status)
            && !self.has_fills()
            && !(self.status == RecoveryStatus::Canceled
                && self
                    .details
                    .as_ref()
                    .is_some_and(|d| !d.pending_cancel && d.net_filled_wei == "0"))
    }

    // 快照只需读取当前市场的成交，避免在每个 tick 扫描历史订单。
    fn index_fills(&self, index: &mut BTreeMap<String, BTreeSet<String>>) {
        let Some(d) = &self.details else { return };
        if self.has_fills() {
            index
                .entry(d.intent.market_id.clone())
                .or_default()
                .insert(self.client_order_id.clone());
        } else if let Some(ids) = index.get_mut(&d.intent.market_id) {
            ids.remove(&self.client_order_id);
        }
    }

    fn index_activity(&self, activity: &mut BTreeMap<String, i64>) {
        if let Some(d) = &self.details {
            let id = &d.intent.market_id;
            if let Some(last) = activity.get_mut(id) {
                *last = (*last).max(self.updated_at_ns);
            } else {
                activity.insert(id.clone(), self.updated_at_ns);
            }
        }
    }

    fn index_token(
        &self,
        tokens: &mut Arc<MarketTokens>,
        markets: &mut BTreeMap<String, Vec<String>>,
    ) {
        let Some(d) = &self.details else { return };
        let id = &d.intent.market_id;
        let side = usize::from(d.intent.outcome == pm_contracts::Outcome::No);
        if tokens.get(id).is_some_and(|pair| pair[side].is_some()) {
            return;
        }
        Arc::make_mut(tokens).entry(id.clone()).or_default()[side] = Some(d.token_id.clone());
        markets
            .entry(d.token_id.clone())
            .or_default()
            .push(id.clone());
    }

    // 终态后的临时成交仍占用资金，断线后还会变成待核对成交。
    fn needs_tracking(&self, session: i64) -> bool {
        !super::account::terminal(self.status) || self.pending_evidence(session)
    }

    fn pending_evidence(&self, session: i64) -> bool {
        self.details.as_ref().is_some_and(|d| {
            d.needs_verification(session)
                || d.settlements
                    .values()
                    .any(|e| e.phase == super::settlement::Phase::Provisional)
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct OrderDetails {
    #[serde(default)]
    pub execution_evidence: ExecutionEvidence,
    #[serde(default)]
    pub submitted_session: i64,
    #[serde(default)]
    pub approval_scope: Vec<pm_nautilus::venue::predict::chain::Approval>,
    #[serde(default)]
    pub verification_required: Option<String>,
    pub intent: pm_contracts::TradeIntent,
    pub token_id: String,
    pub maker_amount: String,
    pub taker_amount: String,
    pub created_at_ns: i64,
    pub order_id: Option<String>,
    pub filled_wei: String,
    #[serde(default)]
    pub net_filled_wei: String,
    #[serde(default)]
    pub applied_settlement_ids: Vec<String>,
    #[serde(default)]
    pub fee_rate_bps: Option<u32>,
    #[serde(default)]
    pub settlements: BTreeMap<String, super::settlement::Entry>,
    pub order_status: pm_contracts::OrderEventStatus,
    pub pending_cancel: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejection_reason: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ExecutionEvidence {
    // 兼容旧恢复日志，盘口推断的待结算量不再占用额度。
    #[serde(default, rename = "matchHoldUntilNs", skip_serializing)]
    pub legacy_match_hold_until_ns: Option<i64>,
    #[serde(default)]
    pub execution_semantics_version: Option<u8>,
    #[serde(default)]
    pub lock_received_ns: Option<i64>,
    #[serde(default)]
    pub lock_delay_ns: Option<u64>,
    pub accepted_source: Option<String>,
    pub accepted_at_ns: Option<i64>,
    #[serde(default)]
    pub venue_details: BTreeMap<String, serde_json::Value>,
    pub last_command: Option<pm_contracts::ExecutionCommandUpdate>,
    #[serde(default)]
    pub cancel_attempts: u64,
    pub cancel_dispatched_ns: Option<i64>,
}

impl OrderDetails {
    pub(crate) fn needs_verification(&self, session: i64) -> bool {
        self.verification_required.is_some()
            || (self.execution_evidence.accepted_source.is_none()
                && matches!(
                    self.order_status,
                    pm_contracts::OrderEventStatus::Accepted
                        | pm_contracts::OrderEventStatus::PartiallyFilled
                ))
            || self.settlements.values().any(|e| {
                e.evidence.quarantine.is_some()
                    || (e.phase == super::settlement::Phase::Provisional
                        && (e.evidence.session != session
                            || e.evidence.source == super::settlement::Source::Legacy))
                    || (e.phase == super::settlement::Phase::Failed
                        && e.evidence.verified.is_none())
            })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryStatus {
    Prepared,
    Submitted,
    Unknown,
    Accepted,
    Rejected,
    Canceled,
    Filled,
    Expired,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TransactionStatus {
    Unknown,
    Submitted,
    Confirmed,
    Failed,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ChainRecord {
    pub hash: String,
    pub chain_id: u64,
    pub nonce: u64,
    pub status: TransactionStatus,
}

impl PredictExecutionState {
    fn read_baseline_bytes(&self) -> Result<Option<Vec<u8>>> {
        match fs::read(self.journal.with_file_name("predict-account-baseline.json")) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn load_account_baseline(&self) -> Result<Option<super::account::AccountBaseline>> {
        self.read_baseline_bytes()?
            .map(|bytes| super::account::AccountBaseline::decode(&self.journal, &bytes))
            .transpose()
    }

    pub(crate) fn ensure_account_baseline(
        &mut self,
        account: &super::account::Account,
    ) -> Result<()> {
        let Some(bytes) = self.read_baseline_bytes()? else {
            return self.save_account_baseline(account);
        };
        self.check_log()?;
        // 发布失败后仍允许基于完整旧快照处理撤单期间的成交，但禁止再发布和新增风险。
        if self.checkpoint_failed() {
            super::account::AccountBaseline::decode(&self.journal, &bytes)?;
            return Ok(());
        }
        // 发布中仍可使用原快照，迟到事件只追加到其后的日志。
        if !self.baseline.matches(&bytes) {
            if let Some(writer) = &self.checkpoint
                && writer.matches_pending(&self.journal, &bytes)?
            {
                return Ok(());
            }
            self.finish_checkpoint()?;
        }
        self.baseline.check(&self.journal, bytes)
    }

    fn finish_checkpoint(&mut self) -> Result<()> {
        if let Some(mut writer) = self.checkpoint.take() {
            self.checkpoint_failed = true;
            self.baseline = writer.join()?;
            self.checkpoint_failed = false;
        }
        Ok(())
    }

    pub(crate) fn save_account_baseline(
        &mut self,
        account: &super::account::Account,
    ) -> Result<()> {
        self.checkpoint_account(account, false)
    }

    pub(super) fn checkpoint_account(
        &mut self,
        account: &super::account::Account,
        routine: bool,
    ) -> Result<()> {
        let background = routine && self.background.is_some() && account.ready;
        if background {
            self.finish_checkpoint()?;
            self.check_journal()?;
        } else {
            self.flush_journal()?;
        }
        let target = self.journal.with_file_name("predict-account-baseline.json");
        let previous = self.read_baseline_bytes()?;
        let established = previous.is_some();
        if let Some(bytes) = previous {
            self.baseline.check(&target, bytes)?;
            let backup = target.with_extension("v1.bak");
            if let Some(old) = self.baseline.legacy()
                && !backup.exists()
            {
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(backup)?;
                file.write_all(old)?;
                file.sync_all()?;
            }
        } else {
            self.baseline = Default::default();
        }
        let plan = super::account::history::Plan::new(account, self, &self.baseline)?;
        let prior = self.baseline.slot();
        // 只有已建立恢复点的 Maker 例行归档可以延后，首次建账、资金调整和停机均同步提交。
        if background && established {
            let journal = self
                .pending_journal
                .as_ref()
                .context("Predict background journal missing")?
                .0
                .try_clone()?;
            self.checkpoint = Some(super::account::history::Writer::start(
                plan, target, prior, journal,
            )?);
            return Ok(());
        }
        if background {
            self.flush_journal()?;
        }
        let mut next = plan.encode()?;
        next.replace(&target, prior, None)?;
        // 目录同步失败时不能确定哪一代已提交，禁止后续覆盖任一历史槽。
        self.checkpoint_failed = true;
        next.sync(&target, prior)?;
        self.checkpoint_failed = false;
        self.baseline = next;
        Ok(())
    }

    pub fn open(state_dir: &Path, identity: &PredictStateIdentity) -> Result<Self> {
        ensure!(
            identity.schema_version == 2,
            "Predict state identity version invalid"
        );
        fs::create_dir_all(state_dir)?;
        let lock = crate::state::lock(state_dir)?;
        let marker = state_dir.join("predict-execution.json");
        let mut legacy = None;
        if marker.exists() {
            let raw: serde_json::Value = serde_json::from_slice(&fs::read(&marker)?)?;
            let explicit_mode = raw.get("walletMode").is_some();
            let saved: PredictStateIdentity = serde_json::from_value(raw)?;
            ensure!(
                saved.schema_version != 2 || explicit_mode,
                "Predict v2 state identity requires explicit walletMode"
            );
            let mut compatible = saved.clone();
            if saved.schema_version == 1 {
                ensure!(
                    identity.wallet_mode == super::execution_config::PredictWalletMode::Eoa
                        && saved.wallet_mode == identity.wallet_mode
                        && saved.wallet_address == saved.maker_address,
                    "Predict legacy identity is not an EOA; use an independent stateDir"
                );
                compatible.schema_version = 2;
                legacy = Some(fs::read(&marker)?);
            }
            ensure!(
                compatible == *identity,
                "Predict execution state identity mismatch"
            );
        } else {
            for entry in fs::read_dir(state_dir)? {
                ensure!(
                    entry?.file_name() == ".runtime.lock",
                    "Predict stateDir contains foreign state"
                );
            }
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&marker)?;
            serde_json::to_writer(&mut file, identity)?;
            file.sync_all()?;
        }
        let active = active_directory(state_dir)?;
        let retired: BTreeMap<String, super::compaction::RetiredOrder> =
            if active.join("retired-orders.json").exists() {
                serde_json::from_slice(&fs::read(active.join("retired-orders.json"))?)?
            } else {
                BTreeMap::new()
            };
        let mut by_hash = HashMap::new();
        let mut retired_tokens = BTreeMap::new();
        let mut retired_fills = Vec::new();
        for (id, r) in &retired {
            r.validate()?;
            retired_tokens.insert(r.token_id.clone(), r.market_id.parse()?);
            if !r.settlements.is_empty() {
                retired_fills.push(id.clone());
            }
            ensure!(
                id == &r.client_order_id
                    && by_hash
                        .insert(r.order_hash.to_ascii_lowercase(), id.clone())
                        .is_none(),
                "Predict retired identity duplicate"
            );
        }
        let journal = active.join("execution-recovery.jsonl");
        let mut records = BTreeMap::new();
        if journal.exists() {
            let data = fs::read(&journal)?;
            ensure!(
                data.is_empty() || data.ends_with(b"\n"),
                "Predict recovery journal has incomplete tail; manual reconciliation required"
            );
            for line in data.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
                let record: PredictRecoveryRecord = serde_json::from_slice(line)
                    .map_err(|_| anyhow::anyhow!("Predict recovery journal invalid"))?;
                validate_record(&record)?;
                if let Some(retired) = retired.get(&record.client_order_id) {
                    retired.check_record(&record)?;
                    continue;
                }
                if let Some(previous) = records.get(&record.client_order_id) {
                    let previous: &PredictRecoveryRecord = previous;
                    ensure!(
                        previous.order_hash == record.order_hash,
                        "Predict recovery identity changed"
                    );
                }
                records.insert(record.client_order_id.clone(), record);
            }
        }
        let mut transactions = BTreeMap::new();
        let tx_journal = active.join("approval-transactions.jsonl");
        if tx_journal.exists() {
            let bytes = fs::read(tx_journal)?;
            ensure!(
                bytes.is_empty() || bytes.ends_with(b"\n"),
                "Predict approval journal has incomplete tail"
            );
            for line in bytes.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
                let record: ChainRecord = serde_json::from_slice(line)
                    .map_err(|_| anyhow::anyhow!("Predict approval journal invalid"))?;
                ensure!(
                    record.chain_id == identity.chain_id && valid_hash(&record.hash),
                    "Predict approval identity invalid"
                );
                transactions.insert(record.hash.clone(), record);
            }
        }
        if let Some(original) = legacy {
            let backup = state_dir.join("predict-execution.v1.json");
            if backup.exists() {
                ensure!(
                    fs::read(&backup)? == original,
                    "Predict legacy identity backup mismatch"
                );
            } else {
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&backup)?;
                file.write_all(&original)?;
                file.sync_all()?;
            }
            let pending = state_dir.join("predict-execution.upgrade.json");
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&pending)?;
            serde_json::to_writer(&mut file, identity)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&pending, &marker)?;
            pm_archive::files::sync_parent(&marker)?;
        }
        let session_id = pm_market_data::time::now_ns();
        let mut active = BTreeSet::new();
        let mut with_fills = BTreeMap::new();
        let mut gap_checks = BTreeSet::new();
        let mut market_tokens = Arc::new(MarketTokens::new());
        let mut token_markets = BTreeMap::new();
        let mut market_activity = BTreeMap::new();
        for (id, record) in &records {
            record.index_activity(&mut market_activity);
            if let Some(hash) = &record.order_hash {
                ensure!(
                    by_hash
                        .insert(hash.to_ascii_lowercase(), id.clone())
                        .is_none(),
                    "Predict recovery hash already reserved"
                );
                record.index_token(&mut market_tokens, &mut token_markets);
                if record.check_after_gap() {
                    gap_checks.insert(hash.to_ascii_lowercase());
                }
            }
            if record.needs_tracking(session_id) {
                active.insert(id.clone());
            }
            record.index_fills(&mut with_fills);
        }
        Ok(Self {
            session_id,
            background: None,
            checkpoint: None,
            checkpoint_failed: false,
            _lock: lock,
            chain_id: identity.chain_id,
            journal,
            sync_on_terminal: false,
            pending_journal: None,
            #[cfg(test)]
            journal_syncs: 0,
            records,
            by_hash: KnownOrders(Arc::new(RwLock::new(by_hash))),
            market_tokens,
            token_markets,
            market_activity,
            active,
            with_fills,
            permission_revision: 0,
            permission_changes: VecDeque::new(),
            gap_checks,
            retired_tokens,
            retired_fills,
            write_failed: false,
            baseline: Default::default(),
            archived_markets: Default::default(),
            archive_cutoff: 0,
            archive_proof: Default::default(),
            transactions,
            audit_records: None,
            retired,
        })
    }

    pub fn records(&self) -> &BTreeMap<String, PredictRecoveryRecord> {
        &self.records
    }

    pub(super) fn active_records(&self) -> impl Iterator<Item = &PredictRecoveryRecord> {
        self.active.iter().map(|id| &self.records[id])
    }

    pub(super) fn permission_records(&self) -> impl Iterator<Item = &PredictRecoveryRecord> {
        self.account_records()
            .filter(|r| r.has_settlements() || self.active.contains(&r.client_order_id))
    }

    // 每项授权独立追赶变更。落后于窗口时由调用者重算，不能漏扣历史成交。
    pub(super) fn permission_changes(&self, since: u64) -> Option<impl Iterator<Item = &str>> {
        let n = usize::try_from(self.permission_revision.checked_sub(since)?).ok()?;
        (n <= self.permission_changes.len()).then(|| {
            self.permission_changes
                .iter()
                .rev()
                .take(n)
                .map(String::as_str)
        })
    }

    pub(super) fn account_records(&self) -> impl Iterator<Item = &PredictRecoveryRecord> {
        self.projected_records(true)
    }

    pub(super) fn projected_records(
        &self,
        include_archived: bool,
    ) -> impl Iterator<Item = &PredictRecoveryRecord> {
        // 终态订单保留成交、回滚与授权记录，零成交撤单仍可通过哈希找回。
        let full = include_archived
            .then_some(&self.with_fills)
            .into_iter()
            .flat_map(|m| m.values());
        let live = (!include_archived)
            .then_some(&self.market_activity)
            .into_iter()
            .flat_map(|m| m.keys())
            .filter_map(|id| self.with_fills.get(id));
        self.active_records()
            .filter(|r| !r.has_fills())
            .chain(full.chain(live).flatten().map(|id| &self.records[id]))
    }

    pub(super) fn install_history(&mut self, changes: super::account::history::Changes) {
        if changes.archive.is_empty() && changes.reopen.is_empty() {
            return;
        }
        let archived = Arc::make_mut(&mut self.archived_markets);
        for id in changes.reopen {
            if let Some(old) = archived.remove(&id) {
                self.market_activity.insert(id, old.last);
            }
        }
        for (id, market) in changes.archive {
            self.market_activity.remove(&id);
            archived.insert(id, market);
        }
    }

    pub(super) fn market_records(
        &self,
        market: &str,
    ) -> impl Iterator<Item = &PredictRecoveryRecord> {
        self.with_fills
            .get(market)
            .into_iter()
            .flatten()
            .map(|id| &self.records[id])
    }

    pub(super) fn market_fills(&self, market: &str) -> impl Iterator<Item = &OrderDetails> {
        self.market_records(market)
            .filter_map(|r| r.details.as_ref())
    }

    pub(super) fn recovery_records(
        &self,
        full: bool,
        gap: bool,
    ) -> Box<dyn Iterator<Item = &PredictRecoveryRecord> + '_> {
        if full {
            Box::new(self.records.values())
        } else {
            Box::new(self.projected_records(gap))
        }
    }

    pub(super) fn id_by_hash(&self, hash: &str) -> Option<String> {
        self.by_hash
            .0
            .read()
            .expect("Predict hash index")
            .get(&hash.to_ascii_lowercase())
            .cloned()
    }

    pub(super) fn record_by_hash(&self, hash: &str) -> Option<&PredictRecoveryRecord> {
        self.records.get(&self.id_by_hash(hash)?)
    }

    pub(super) fn market_needs_verification(&self, market_id: &str) -> bool {
        self.active_records().any(|r| {
            r.details.as_ref().is_some_and(|d| {
                d.intent.market_id == market_id && d.needs_verification(self.session_id)
            })
        })
    }

    pub(crate) fn enable_audit(&mut self) {
        self.audit_records = Some(Vec::new());
    }

    pub(crate) fn drain_audit(&mut self) -> Vec<PredictRecoveryRecord> {
        self.audit_records
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    pub fn transactions(&self) -> &BTreeMap<String, ChainRecord> {
        &self.transactions
    }

    pub fn append_transaction(&mut self, record: ChainRecord) -> Result<()> {
        ensure!(
            !self.write_failed && valid_hash(&record.hash) && record.chain_id == self.chain_id,
            "Predict approval record invalid"
        );
        if let Some(previous) = self.transactions.get(&record.hash) {
            ensure!(
                previous.nonce == record.nonce,
                "Predict approval nonce changed"
            );
            ensure!(
                !matches!(
                    previous.status,
                    TransactionStatus::Confirmed | TransactionStatus::Failed
                ) || previous.status == record.status,
                "Predict approval terminal status changed"
            );
        }
        self.write_failed = true;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.journal.with_file_name("approval-transactions.jsonl"))?;
        serde_json::to_writer(&mut file, &record)?;
        file.write_all(b"\n")?;
        file.sync_data()?;
        self.transactions.insert(record.hash.clone(), record);
        self.write_failed = false;
        Ok(())
    }

    pub(super) fn start_journal_sync(&mut self, interval: Duration) -> Result<()> {
        if self.sync_on_terminal || interval.is_zero() {
            return Ok(());
        }
        ensure!(
            self.background.is_none() && self.pending_journal.is_none(),
            "Predict journal already active"
        );
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.journal)?;
        pm_archive::files::sync_parent(&self.journal)?;
        let sync_file = file.try_clone()?;
        self.background = Some(JournalSync::start(interval, move || sync_file.sync_data())?);
        self.pending_journal = Some((file, Instant::now()));
        Ok(())
    }

    pub(super) fn check_log(&self) -> Result<()> {
        ensure!(
            !self.write_failed,
            "Predict recovery write failed; restart and reconciliation required"
        );
        if let Some(worker) = &self.background {
            worker.check()?;
        }
        Ok(())
    }

    pub(super) fn checkpoint_outstanding(&self) -> bool {
        self.checkpoint_failed || self.checkpoint.is_some()
    }

    fn checkpoint_failed(&self) -> bool {
        self.checkpoint_failed || self.checkpoint.as_ref().is_some_and(|w| w.failed())
    }

    pub(super) fn check_journal(&self) -> Result<()> {
        self.check_log()?;
        ensure!(
            !self.checkpoint_failed(),
            "Predict account checkpoint failed; restart and reconciliation required"
        );
        Ok(())
    }

    pub fn reserve(&mut self, record: &PredictRecoveryRecord) -> Result<()> {
        self.check_journal()?;
        ensure!(
            !self.retired.contains_key(&record.client_order_id),
            "Predict retired order cannot be reserved again"
        );
        ensure!(
            record.status == RecoveryStatus::Unknown && record.order_hash.is_some(),
            "Predict reservation requires hash and unknown state"
        );
        ensure!(
            !self.records.contains_key(&record.client_order_id),
            "Predict client id already reserved"
        );
        ensure!(
            !self.active_records().any(|r| r.details.is_none()
                && matches!(
                    r.status,
                    RecoveryStatus::Prepared | RecoveryStatus::Submitted | RecoveryStatus::Unknown
                )),
            "Predict unresolved submission blocks new orders"
        );
        self.append(record)?;
        self.check_journal()
    }

    pub fn append(&mut self, record: &PredictRecoveryRecord) -> Result<()> {
        self.write_record(record, false)
    }

    pub(super) fn append_control(&mut self, record: &PredictRecoveryRecord) -> Result<()> {
        if self.background.is_some() {
            return self.append(record);
        }
        // 同步模式下，空撤和补单的 reserve 可共用一次刷盘。
        use pm_contracts::OrderEventStatus;
        let previous = self
            .records
            .get(&record.client_order_id)
            .and_then(|r| r.details.as_ref());
        let defer = previous
            .zip(record.details.as_ref())
            .is_some_and(|(old, d)| {
                if d.order_id.is_none() || old.order_id != d.order_id {
                    return false;
                }
                match (record.status, d.order_status) {
                    (RecoveryStatus::Accepted, OrderEventStatus::Accepted) => true,
                    (RecoveryStatus::Canceled, OrderEventStatus::Canceled) => {
                        !self.sync_on_terminal
                            && old.pending_cancel
                            && d.intent.post_only
                            && d.filled_wei == "0"
                            && d.settlements.is_empty()
                            && d.applied_settlement_ids.is_empty()
                            && !d.needs_verification(self.session_id)
                    }
                    _ => false,
                }
            });
        self.write_record(record, defer)
    }

    pub(super) fn flush_control(&mut self, preparing: bool) -> Result<()> {
        if self.checkpoint.as_ref().is_some_and(|w| w.finished()) {
            self.finish_checkpoint()?;
        }
        if self.background.is_some() {
            return self.check_journal();
        }
        // 行情可能先于已在准备的补单唤醒主循环。只合并短时间内的写入，不等待或推迟发单。
        if self.sync_on_terminal
            || (preparing
                && self
                    .pending_journal
                    .as_ref()
                    .is_some_and(|(_, since)| since.elapsed() < Duration::from_millis(1)))
        {
            return Ok(());
        }
        self.flush_journal()
    }

    pub(super) fn flush_journal(&mut self) -> Result<()> {
        // 即使归档失败，也必须先把最后一批撤单及成交证据刷盘。
        let checkpoint = self.finish_checkpoint();
        if let Some(worker) = &self.background {
            worker.flush()?;
        }
        checkpoint?;
        self.check_journal()?;
        if self.background.is_some() {
            return Ok(());
        }
        if let Some((file, _)) = self.pending_journal.take() {
            self.write_failed = true;
            self.sync_journal(&file)?;
            self.write_failed = false;
        }
        Ok(())
    }

    fn sync_journal(&mut self, file: &File) -> Result<()> {
        file.sync_data()?;
        #[cfg(test)]
        {
            self.journal_syncs += 1;
        }
        Ok(())
    }

    fn write_record(&mut self, record: &PredictRecoveryRecord, defer: bool) -> Result<()> {
        telemetry::diagnostic("predict_state", &record.client_order_id, "enter");
        ensure!(
            !self.write_failed,
            "Predict recovery write failed; restart and reconciliation required"
        );
        validate_record(record)?;
        if let Some(retired) = self.retired.get(&record.client_order_id) {
            retired.check_record(record)?;
            return Ok(());
        }
        let id = &record.client_order_id;
        let mut new_hash = None;
        if let Some(previous) = self.records.get(id) {
            ensure!(
                previous.order_hash == record.order_hash
                    && previous.details.as_ref().is_none_or(|old| record
                        .details
                        .as_ref()
                        .is_some_and(|new| old.intent.market_id == new.intent.market_id
                            && old.token_id == new.token_id)),
                "Predict recovery identity changed"
            );
        } else if let Some(hash) = &record.order_hash {
            let hash = hash.to_ascii_lowercase();
            ensure!(
                !self.by_hash.contains(&hash),
                "Predict hash already reserved"
            );
            new_hash = Some(hash);
        }
        telemetry::diagnostic("predict_state", &record.client_order_id, "validated");
        self.write_failed = true;
        let (mut file, since) = match self.pending_journal.take() {
            Some(pending) => pending,
            None => (
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.journal)?,
                Instant::now(),
            ),
        };
        telemetry::diagnostic("predict_state", &record.client_order_id, "opened");
        // 整行追加，避免 JSON 序列化时逐字段调用文件写入。
        let mut line = serde_json::to_vec(record)?;
        line.push(b'\n');
        file.write_all(&line)?;
        telemetry::diagnostic("predict_state", &record.client_order_id, "written");
        // 全部订单共用一个追加日志，任何一次同步都覆盖此前所有记录。
        // 后台失败时禁止新单，清理撤单仍可尝试同步保存。
        let deferred = match &self.background {
            Some(worker) => worker.notify(),
            None => defer || (self.sync_on_terminal && !super::account::terminal(record.status)),
        };
        if deferred {
            self.pending_journal = Some((file, since));
            telemetry::diagnostic("predict_state", &record.client_order_id, "sync_deferred");
        } else {
            self.sync_journal(&file)?;
            telemetry::diagnostic("predict_state", &record.client_order_id, "synced");
        }
        if let Some(hash) = new_hash {
            self.by_hash
                .0
                .write()
                .expect("Predict hash index")
                .insert(hash, id.clone());
            record.index_token(&mut self.market_tokens, &mut self.token_markets);
        }
        if record.needs_tracking(self.session_id) {
            self.active.insert(id.clone());
        } else {
            self.active.remove(id);
        }
        record.index_fills(&mut self.with_fills);
        if let Some(d) = &record.details
            && self.archived_markets.contains_key(&d.intent.market_id)
            && let Some(old) = Arc::make_mut(&mut self.archived_markets).remove(&d.intent.market_id)
        {
            self.market_activity
                .insert(d.intent.market_id.clone(), old.last);
        }
        record.index_activity(&mut self.market_activity);
        if let Some(hash) = &record.order_hash {
            if record.check_after_gap() {
                self.gap_checks.insert(hash.to_ascii_lowercase());
            } else if !self.gap_checks.is_empty() {
                self.gap_checks.remove(&hash.to_ascii_lowercase());
            }
        }
        let old = self.records.insert(id.clone(), record.clone());
        // 有成交的订单撤单、冲正、移除最后一笔结算时，额度贡献都可能变化。
        if record.has_settlements()
            || old
                .as_ref()
                .is_some_and(PredictRecoveryRecord::has_settlements)
        {
            self.permission_revision = self.permission_revision.wrapping_add(1);
            if self.permission_changes.len() == 256 {
                self.permission_changes.pop_front();
            }
            self.permission_changes.push_back(id.clone());
        }
        if let Some(records) = &mut self.audit_records {
            records.push(record.clone());
        }
        self.write_failed = false;
        telemetry::diagnostic("predict_state", &record.client_order_id, "return");
        Ok(())
    }
}

fn validate_record(record: &PredictRecoveryRecord) -> Result<()> {
    if let Some(details) = &record.details {
        use pm_contracts::Validate;
        details.intent.validate()?;
        let evidence = &details.execution_evidence;
        ensure!(
            evidence.execution_semantics_version.is_none_or(|v| v == 2),
            "Predict execution semantics version invalid"
        );
        ensure!(
            evidence.accepted_source.as_deref().is_none_or(|s| matches!(
                s,
                "execution_fact" | "wallet_order_accepted" | "rest_open"
            )),
            "Predict acceptance source invalid"
        );
        ensure!(
            (evidence.cancel_attempts == 0) == evidence.cancel_dispatched_ns.is_none(),
            "Predict cancel dispatch evidence incomplete"
        );
        if let Some(command) = &evidence.last_command {
            command.validate()?;
            ensure!(
                command.venue == pm_contracts::auxiliary::Venue::Predict
                    && command.client_order_id == record.client_order_id
                    && command.market_id == details.intent.market_id
                    && command.instrument_id == details.intent.instrument_id
                    && command.venue_order_id == details.order_id
                    && command
                        .attempt
                        .is_some_and(|n| n > 0 && n <= evidence.cancel_attempts),
                "Predict cancel command identity invalid"
            );
        }
        ensure!(
            details.created_at_ns >= 0 && details.created_at_ns <= record.updated_at_ns,
            "Predict order creation time invalid"
        );
        for value in [
            &details.token_id,
            &details.filled_wei,
            &details.maker_amount,
            &details.taker_amount,
        ] {
            ensure!(
                value.parse::<alloy_primitives::U256>().is_ok(),
                "Predict order details amount invalid"
            );
        }
        ensure!(
            details.net_filled_wei.is_empty()
                || details
                    .net_filled_wei
                    .parse::<alloy_primitives::U256>()
                    .is_ok(),
            "Predict order net filled amount invalid"
        );
        ensure!(
            details.fee_rate_bps.is_none_or(|bps| bps <= 10_000),
            "Predict fee rate invalid"
        );
        for (id, entry) in &details.settlements {
            use super::settlement::Phase;
            ensure!(!id.is_empty(), "Predict settlement identity missing");
            ensure!(
                entry
                    .evidence
                    .verified
                    .is_none_or(|p| entry.evidence.source.authoritative()
                        && p == entry.phase
                        && entry.evidence.quarantine.is_none()),
                "Predict invalid terminal evidence provenance"
            );
            if entry.fact.is_none() && entry.evidence.quarantine.is_some() {
                ensure!(
                    entry.net == alloy_primitives::U256::ZERO && entry.phase == Phase::Provisional,
                    "Predict quarantine has unproven economic effect"
                );
                continue;
            }
            if entry.phase == Phase::Failed {
                ensure!(
                    entry.net == alloy_primitives::U256::ZERO,
                    "Predict failed settlement has exposure"
                );
            } else {
                let fact = entry
                    .fact
                    .as_ref()
                    .context("Predict settlement facts missing")?;
                let fee = if entry.phase == Phase::Confirmed {
                    entry.actual_fee
                } else {
                    entry.estimated_fee
                }
                .context("Predict settlement fee missing")?;
                ensure!(
                    fact.gross > alloy_primitives::U256::ZERO
                        && entry.net
                            == super::fills::normalize_fill(details.intent.side, fact.gross, fee)?
                                .net_outcome_shares,
                    "Predict settlement net inconsistent"
                );
            }
        }
    }
    ensure!(
        record.schema_version == 1,
        "Unsupported Predict recovery schema"
    );
    ensure!(
        !record.client_order_id.is_empty()
            && record.client_order_id.len() <= 128
            && record
                .client_order_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c)),
        "Invalid client order id"
    );
    ensure!(
        record
            .order_hash
            .as_ref()
            .is_none_or(|hash| hash.len() == 66
                && hash.starts_with("0x")
                && hash[2..].bytes().all(|c| c.is_ascii_hexdigit())),
        "Invalid order hash"
    );
    Ok(())
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 66 && hash.starts_with("0x") && hash[2..].bytes().all(|c| c.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> PredictStateIdentity {
        PredictStateIdentity {
            schema_version: 2,
            wallet_mode: super::super::execution_config::PredictWalletMode::Eoa,
            chain_id: 56,
            wallet_address: "0x0000000000000000000000000000000000000001".into(),
            maker_address: "0x0000000000000000000000000000000000000001".into(),
            trader_id: "TRADER-001".into(),
        }
    }

    #[test]
    fn execution_state_directory_is_exclusive_until_drop() {
        let dir = tempfile::tempdir().unwrap();
        let state = PredictExecutionState::open(dir.path(), &identity()).unwrap();
        assert!(PredictExecutionState::open(dir.path(), &identity()).is_err());
        assert!(crate::state::lock(dir.path()).is_err());
        drop(state);
        let mut wrong_identity = identity();
        wrong_identity.chain_id = 97;
        assert!(PredictExecutionState::open(dir.path(), &wrong_identity).is_err());
        assert!(PredictExecutionState::open(dir.path(), &identity()).is_ok());
    }

    #[test]
    fn foreign_state_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("checkpoint.json"), "{}").unwrap();
        assert!(PredictExecutionState::open(dir.path(), &identity()).is_err());
    }

    #[test]
    fn legacy_eoa_upgrade_preserves_unknown_and_rejects_other_identities() {
        let dir = tempfile::tempdir().unwrap();
        let mut legacy = serde_json::to_value(identity()).unwrap();
        legacy["schemaVersion"] = 1.into();
        legacy.as_object_mut().unwrap().remove("walletMode");
        let original = serde_json::to_vec(&legacy).unwrap();
        let marker = dir.path().join("predict-execution.json");
        fs::write(&marker, &original).unwrap();
        let record = PredictRecoveryRecord {
            schema_version: 1,
            updated_at_ns: 10,
            client_order_id: "unknown-1".into(),
            order_hash: Some(format!("0x{}", "ab".repeat(32))),
            status: RecoveryStatus::Unknown,
            details: None,
        };
        let journal = dir.path().join("execution-recovery.jsonl");
        let bytes = format!("{}\n", serde_json::to_string(&record).unwrap());
        fs::write(&journal, &bytes).unwrap();
        let mut state = PredictExecutionState::open(dir.path(), &identity()).unwrap();
        assert_eq!(state.records()["unknown-1"], record);
        assert!(state.reserve(&record).is_err());
        assert_eq!(fs::read(&journal).unwrap(), bytes.as_bytes());
        assert_eq!(
            fs::read(dir.path().join("predict-execution.v1.json")).unwrap(),
            original
        );
        assert_eq!(
            serde_json::from_slice::<PredictStateIdentity>(&fs::read(&marker).unwrap()).unwrap(),
            identity()
        );
        drop(state);
        for field in [
            "walletMode",
            "walletAddress",
            "makerAddress",
            "chainId",
            "traderId",
        ] {
            let mut wrong = serde_json::to_value(identity()).unwrap();
            wrong[field] = match field {
                "walletMode" => "predict_account".into(),
                "chainId" => 97.into(),
                _ => "different".into(),
            };
            assert!(
                PredictExecutionState::open(dir.path(), &serde_json::from_value(wrong).unwrap())
                    .is_err(),
                "{field}"
            );
        }
    }

    fn legacy_details() -> OrderDetails {
        let value = serde_json::json!({
            "intent": {"market_id":"123","instrument_id":"yes","outcome":"YES","side":"BUY","order_kind":"LIMIT","time_in_force":"GTC","quantity":1.0,"quantity_unit":"BASE","limit_price":0.4,"post_only":false,"position_effect":"OPEN_OR_INCREASE","valid_until_ns":null,"reason":"fixture"},
            "tokenId":"123",
            "makerAmount":"400000000000000000",
            "takerAmount":"1000000000000000000",
            "createdAtNs":1,
            "orderId":"order-1",
            "filledWei":"0",
            "orderStatus":"ACCEPTED",
            "pendingCancel":false
        });
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn legacy_order_details_default_to_empty_net_progress() {
        let details = legacy_details();
        assert!(details.net_filled_wei.is_empty());
        assert!(details.applied_settlement_ids.is_empty());
        assert!(details.fee_rate_bps.is_none());
        assert!(details.settlements.is_empty());
    }

    #[test]
    fn permission_history_tracks_late_fills_corrections_and_recovery() -> Result<()> {
        use super::super::{
            fills::{FeeAsset, FillFee},
            settlement::{Entry, Evidence, Fact, Phase, Source},
            wallet::tests::wallet,
        };
        use alloy_primitives::U256;
        use pm_contracts::{OrderEventStatus, OrderSide};
        let dir = tempfile::tempdir()?;
        let mut state = PredictExecutionState::open(dir.path(), &identity())?;
        let wallet = wallet(false);
        let step = pm_nautilus::venue::predict::chain::approvals(56, false, false, OrderSide::Buy)?
            .remove(0);
        let observed = [(step, U256::from(1000))];
        wallet.apply_capacities(&observed, &state)?;
        let remaining =
            |s: &PredictExecutionState| -> Result<U256> { Ok(wallet.permission_snapshot(s)?[0].1) };
        assert_eq!(remaining(&state)?, U256::from(1000));

        let mut order = PredictRecoveryRecord {
            schema_version: 1,
            updated_at_ns: 2,
            client_order_id: "order-1".into(),
            order_hash: Some(format!("0x{}", "ab".repeat(32))),
            status: RecoveryStatus::Accepted,
            details: Some(OrderDetails {
                maker_amount: "400".into(),
                taker_amount: "1000".into(),
                ..legacy_details()
            }),
        };
        state.append(&order)?;
        assert_eq!(remaining(&state)?, U256::from(600));
        order.status = RecoveryStatus::Canceled;
        order.details.as_mut().unwrap().order_status = OrderEventStatus::Canceled;
        state.append(&order)?;
        assert_eq!(remaining(&state)?, U256::from(1000));

        let fee = FillFee {
            asset: FeeAsset::Collateral,
            amount: U256::from(2),
        };
        let mut fill = Entry {
            evidence: Evidence {
                session: state.session_id,
                source: Source::Stream,
                ..Default::default()
            },
            phase: Phase::Provisional,
            revision: 1,
            fact: Some(Fact {
                gross: U256::from(250),
                price: U256::from(400),
                value: U256::from(100),
                is_maker: true,
            }),
            net: U256::from(250),
            estimated_fee: Some(fee),
            actual_fee: None,
            economic_at_ns: None,
            confirmed_at_ns: None,
        };
        let mut post = |s: &mut PredictExecutionState, f: &Entry| {
            let d = order.details.as_mut().unwrap();
            d.filled_wei = f.net.to_string();
            d.net_filled_wei = f.net.to_string();
            d.settlements.insert("fill".into(), f.clone());
            s.append(&order)
        };
        post(&mut state, &fill)?;
        assert_eq!(remaining(&state)?, U256::from(900));
        fill.phase = Phase::Confirmed;
        fill.actual_fee = Some(fee);
        post(&mut state, &fill)?;
        post(&mut state, &fill)?;
        assert_eq!(remaining(&state)?, U256::from(898));
        fill.actual_fee.as_mut().unwrap().amount = U256::MAX;
        post(&mut state, &fill)?;
        assert!(remaining(&state).is_err());
        assert!(remaining(&state).is_err());
        fill.actual_fee.as_mut().unwrap().amount = U256::from(4);
        post(&mut state, &fill)?;
        assert_eq!(remaining(&state)?, U256::from(896));

        let confirmed = fill.clone();
        fill.phase = Phase::Failed;
        fill.net = U256::ZERO;
        fill.evidence.source = Source::Wallet;
        fill.evidence.verified = Some(Phase::Failed);
        post(&mut state, &fill)?;
        assert_eq!(remaining(&state)?, U256::from(1000));
        post(&mut state, &confirmed)?;
        state.permission_changes.clear(); // 模拟使用方落后于变更窗口。
        assert_eq!(remaining(&state)?, U256::from(896));
        drop(state);
        let state = PredictExecutionState::open(dir.path(), &identity())?;
        assert_eq!(remaining(&state)?, U256::from(896));
        wallet.apply_capacities(&observed, &state)?;
        assert_eq!(remaining(&state)?, U256::from(896));
        Ok(())
    }

    #[test]
    fn legacy_upgrade_failures_leave_identity_and_journal_untouched() {
        for failure in ["non-eoa", "account-request", "bad-journal", "write-failure"] {
            let dir = tempfile::tempdir().unwrap();
            let mut requested = identity();
            let mut legacy = serde_json::to_value(&requested).unwrap();
            legacy["schemaVersion"] = 1.into();
            legacy.as_object_mut().unwrap().remove("walletMode");
            if failure == "non-eoa" {
                legacy["makerAddress"] = "different".into();
            }
            if failure == "account-request" {
                requested.wallet_mode =
                    super::super::execution_config::PredictWalletMode::PredictAccount;
            }
            let marker = dir.path().join("predict-execution.json");
            let original = serde_json::to_vec(&legacy).unwrap();
            fs::write(&marker, &original).unwrap();
            let journal = dir.path().join("execution-recovery.jsonl");
            let journal_bytes = if failure == "bad-journal" {
                b"incomplete".as_slice()
            } else {
                b"".as_slice()
            };
            fs::write(&journal, journal_bytes).unwrap();
            if failure == "write-failure" {
                fs::create_dir(dir.path().join("predict-execution.upgrade.json")).unwrap();
            }
            assert!(
                PredictExecutionState::open(dir.path(), &requested).is_err(),
                "{failure}"
            );
            assert_eq!(fs::read(&marker).unwrap(), original);
            assert_eq!(fs::read(&journal).unwrap(), journal_bytes);
        }
    }

    #[test]
    fn v2_identity_cannot_implicitly_default_to_eoa() {
        let dir = tempfile::tempdir().unwrap();
        let mut malformed = serde_json::to_value(identity()).unwrap();
        malformed.as_object_mut().unwrap().remove("walletMode");
        let bytes = serde_json::to_vec(&malformed).unwrap();
        let marker = dir.path().join("predict-execution.json");
        fs::write(&marker, &bytes).unwrap();
        assert!(PredictExecutionState::open(dir.path(), &identity()).is_err());
        assert_eq!(fs::read(&marker).unwrap(), bytes);
    }

    #[test]
    fn failed_background_sync_blocks_new_orders_but_preserves_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = PredictExecutionState::open(dir.path(), &identity()).unwrap();
        state.background = Some(
            JournalSync::start(Duration::from_secs(60), || {
                Err(std::io::Error::other("disk error"))
            })
            .unwrap(),
        );
        let mut order = PredictRecoveryRecord {
            schema_version: 1,
            updated_at_ns: 10,
            client_order_id: "order-1".into(),
            order_hash: Some(format!("0x{}", "ab".repeat(32))),
            status: RecoveryStatus::Unknown,
            details: None,
        };
        state.reserve(&order).unwrap();
        assert!(
            state
                .flush_journal()
                .unwrap_err()
                .to_string()
                .contains("disk error")
        );
        assert!(state.flush_control(false).is_err());
        order.status = RecoveryStatus::Canceled;
        state.append(&order).unwrap();
        assert_eq!(state.journal_syncs, 1);
        let new_order = PredictRecoveryRecord {
            client_order_id: "order-2".into(),
            order_hash: Some(format!("0x{}", "cd".repeat(32))),
            status: RecoveryStatus::Unknown,
            ..order
        };
        assert!(state.reserve(&new_order).is_err());
        assert!(!state.records().contains_key("order-2"));
    }

    #[test]
    fn pending_quote_cannot_defer_control_sync_indefinitely() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = PredictExecutionState::open(dir.path(), &identity()).unwrap();
        let file = File::create(&state.journal).unwrap();
        state.pending_journal = Some((file, Instant::now() + Duration::from_secs(1)));
        state.flush_control(true).unwrap();
        assert_eq!(state.journal_syncs, 0);
        state.pending_journal.as_mut().unwrap().1 = Instant::now() - Duration::from_millis(2);
        state.flush_control(true).unwrap();
        assert_eq!(state.journal_syncs, 1);
    }

    #[test]
    fn unresolved_submission_survives_restart_and_blocks_duplicate_or_new_hash() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = PredictExecutionState::open(dir.path(), &identity()).unwrap();
        let first = PredictRecoveryRecord {
            schema_version: 1,
            updated_at_ns: 10,
            client_order_id: "order-1".into(),
            order_hash: Some(format!("0x{}", "ab".repeat(32))),
            status: RecoveryStatus::Unknown,
            details: None,
        };
        state.reserve(&first).unwrap();
        drop(state);
        let mut state = PredictExecutionState::open(dir.path(), &identity()).unwrap();
        assert_eq!(state.records()["order-1"], first);
        assert!(state.reserve(&first).is_err());
        let next = PredictRecoveryRecord {
            client_order_id: "order-2".into(),
            order_hash: Some(format!("0x{}", "cd".repeat(32))),
            ..first.clone()
        };
        assert!(state.reserve(&next).is_err());
        state
            .append(&PredictRecoveryRecord {
                status: RecoveryStatus::Rejected,
                ..first
            })
            .unwrap();
        state.reserve(&next).unwrap();
        drop(state);
        let mut state = PredictExecutionState::open(dir.path(), &identity()).unwrap();
        assert_eq!(state.active_records().collect::<Vec<_>>(), [&next]);
        let upper_hash = format!("0x{}", "AB".repeat(32));
        assert_eq!(
            state.record_by_hash(&upper_hash).unwrap().status,
            RecoveryStatus::Rejected
        );
        let duplicate = PredictRecoveryRecord {
            client_order_id: "order-3".into(),
            order_hash: Some(upper_hash),
            ..next.clone()
        };
        assert!(state.append(&duplicate).is_err());
        assert_eq!(state.active_records().count(), 1);
        drop(state);
        let mut file = OpenOptions::new()
            .append(true)
            .open(dir.path().join("execution-recovery.jsonl"))
            .unwrap();
        file.write_all(b"{\"clientOrderId\":").unwrap();
        drop(file);
        assert!(PredictExecutionState::open(dir.path(), &identity()).is_err());
    }

    #[test]
    fn recovery_record_contains_only_non_secret_fields() {
        let record = PredictRecoveryRecord {
            schema_version: 1,
            updated_at_ns: 10,
            client_order_id: "client-1".into(),
            order_hash: Some(format!("0x{}", "ab".repeat(32))),
            status: RecoveryStatus::Unknown,
            details: None,
        };
        let encoded = serde_json::to_string(&record).unwrap();
        for secret in ["private_key", "api_key", "jwt", "signature"] {
            assert!(!encoded.to_ascii_lowercase().contains(secret));
        }
        assert!(encoded.contains("clientOrderId"));
        assert!(encoded.contains("unknown"));
        let dir = tempfile::tempdir().unwrap();
        let mut state = PredictExecutionState::open(dir.path(), &identity()).unwrap();
        state.append(&record).unwrap();
        let journal = fs::read_to_string(dir.path().join("execution-recovery.jsonl")).unwrap();
        assert_eq!(
            serde_json::from_str::<PredictRecoveryRecord>(journal.trim()).unwrap(),
            record
        );
    }
}
