//! 在线只拆分账户基线。执行日志、授权和成交索引仍是完整的，迟到回报按原路径处理。
use super::{AccountBaseline, AccountedOrder};
use crate::venue::predict::{
    execution_state::PredictExecutionState, inventory::InventoryAdjustment,
};
use alloy_primitives::Address;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::SystemTime,
};

pub(crate) const FILES: [&str; 2] = [
    "predict-account-history-a.json",
    "predict-account-history-b.json",
];

pub(crate) const HOT_WINDOW_NS: i64 = 30 * 60 * 1_000_000_000;

impl super::Account {
    pub(crate) fn archive_candidates(&self, state: &PredictExecutionState) -> Result<Changes> {
        use crate::venue::predict::settlement::Phase;
        let Some(proof) = &self.last_inventory_adjustment else {
            return Ok(Changes::reset(&state.archived_markets));
        };
        if !self.baseline_verified || self.projection_invalid || self.reconciliation_frozen {
            return Ok(Changes::reset(&state.archived_markets));
        }
        let cutoff = self.updated_at_ns.saturating_sub(HOT_WINDOW_NS);
        // 按整场最近一次订单变化计算，零成交撤单也会推迟归档。
        let flat = |tokens: &[Option<String>; 2]| {
            tokens.iter().flatten().all(|t| {
                self.positions.get(t).is_none_or(|q| q.is_zero())
                    && proof.target.get(t).is_none_or(|q| q.is_zero())
                    && !self.dust_differences.contains_key(t)
            })
        };
        let hot = state
            .market_activity
            .iter()
            .filter(|(id, last)| {
                **last > 0 && **last < cutoff && state.market_tokens.get(*id).is_some_and(flat)
            })
            .map(|(id, _)| id.as_str());
        let mut markets: BTreeSet<_> = hot.collect();
        let mut changes = Changes::default();
        let same_proof = state
            .archive_proof
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(old, proof));
        if cutoff < state.archive_cutoff {
            for (id, m) in state.archived_markets.iter() {
                if m.last >= cutoff {
                    changes.exclude(&state.archived_markets, id);
                }
            }
        }
        let mut block = |id: &str| {
            markets.remove(id);
            changes.exclude(&state.archived_markets, id);
        };
        let changed_proof = (!same_proof).then_some(&proof.target).into_iter().flatten();
        for token in self
            .positions
            .iter()
            .chain(changed_proof)
            .filter_map(|(id, q)| (!q.is_zero()).then_some(id))
            .chain(self.dust_differences.keys())
        {
            if let Some(ids) = state.token_markets.get(token) {
                for id in ids {
                    block(id);
                }
            }
        }
        for order in self.orders.values().filter(|o| o.status == "OPEN") {
            block(&order.market_id.to_string());
        }
        for id in proof.position_markets.values() {
            block(&id.to_string());
        }
        for hash in self
            .unresolved_orders
            .keys()
            .chain(self.external_signals.keys())
            .chain(self.external_failed.iter().map(|(hash, _)| hash))
        {
            if let Some(d) = state.record_by_hash(hash).and_then(|r| r.details.as_ref()) {
                block(&d.intent.market_id);
            }
        }
        for hash in &state.gap_checks {
            if let Some(d) = state.record_by_hash(hash).and_then(|r| r.details.as_ref())
                && d.pending_cancel
            {
                block(&d.intent.market_id);
            }
        }
        // 订单变化会立即移出归档。新证明仍覆盖全部旧成交时，只有热订单需要逐笔核验。
        let covered = same_proof
            || state.archive_proof.as_ref().is_some_and(|old| {
                old.covered_settlements
                    .is_subset(&proof.covered_settlements)
            });
        for r in state.projected_records(!covered) {
            let Some(d) = &r.details else { continue };
            let market = d.intent.market_id.as_str();
            if !markets.contains(market) && !state.archived_markets.contains_key(market) {
                continue;
            }
            let verified = super::terminal(r.status)
                && !d.pending_cancel
                && !r.needs_match_recovery(state.session_id)
                && !d.settlements.is_empty()
                && d.applied_settlement_ids
                    .iter()
                    .all(|id| d.settlements.contains_key(id))
                && r.order_hash.as_ref().is_some_and(|hash| {
                    d.settlements.iter().all(|(id, entry)| match entry.phase {
                        Phase::Provisional => false,
                        Phase::Failed => entry.evidence.verified == Some(Phase::Failed),
                        Phase::Confirmed => proof
                            .covered_settlements
                            .contains(&(hash.to_ascii_lowercase(), id.clone())),
                    })
                });
            if !verified {
                markets.remove(market);
                changes.exclude(&state.archived_markets, market);
            }
        }
        for id in markets {
            let orders = state
                .market_records(id)
                .map(|r| {
                    let d = r
                        .details
                        .as_ref()
                        .context("Predict archived order missing details")?;
                    let (id, order) = AccountedOrder::capture(r, d)?;
                    Ok(FrozenOrder {
                        id,
                        order,
                        created_at_ns: d.created_at_ns,
                        gross: super::integer(&d.filled_wei)?,
                    })
                })
                .collect::<Result<_>>()?;
            changes.archive.insert(
                id.to_owned(),
                Arc::new(Market {
                    orders,
                    last: state.market_activity[id],
                }),
            );
        }
        Ok(changes)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reference {
    slot: usize,
    sha256: String,
    orders: usize,
    #[serde(skip)]
    stamp: Option<(u64, SystemTime)>,
    #[serde(skip)]
    saved: Option<Arc<Saved>>,
}

// 只在本进程成功写出后复用。任一旧场次、合约或库存证明变化都会切断共享。
struct Saved {
    // 仅保留代际身份。没有在途读写时，让 make_mut 直接修改索引并使旧弱引用失效。
    markets: std::sync::Weak<Markets>,
    contracts: Arc<BTreeMap<String, Address>>,
    proof: Arc<InventoryAdjustment>,
    bytes: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct History {
    orders: BTreeMap<String, AccountedOrder>,
    token_contracts: BTreeMap<String, Address>,
    last_inventory_adjustment: InventoryAdjustment,
}

impl Reference {
    fn path(&self, target: &Path) -> Result<PathBuf> {
        Ok(target.with_file_name(
            FILES
                .get(self.slot)
                .context("Predict history slot invalid")?,
        ))
    }

    fn stamp(&self, target: &Path) -> Result<(u64, SystemTime)> {
        let meta = fs::metadata(self.path(target)?)?;
        Ok((meta.len(), meta.modified()?))
    }
}

#[derive(Default, Clone)]
pub(crate) struct Cache {
    bytes: Vec<u8>,
    version: u8,
    history: Option<Reference>,
}

impl Cache {
    pub(crate) fn check(&mut self, target: &Path, bytes: Vec<u8>) -> Result<()> {
        // 热文件逐字节检查。历史代在持有独占锁期间不可变，替换或修改后重新核验。
        if self.unchanged(target, &bytes)? {
            return Ok(());
        }
        let baseline = AccountBaseline::decode(target, &bytes)?;
        *self = baseline.cache(bytes);
        Ok(())
    }

    pub(crate) fn reusable(
        &self,
        account: &super::Account,
        state: &PredictExecutionState,
    ) -> Option<Reference> {
        if let Some(h) = &self.history
            && let Some(saved) = &h.saved
            && saved
                .markets
                .ptr_eq(&Arc::downgrade(&state.archived_markets))
            && Arc::ptr_eq(&saved.contracts, &account.token_contracts)
            && account
                .last_inventory_adjustment
                .as_ref()
                .is_some_and(|proof| Arc::ptr_eq(&saved.proof, proof))
            && saved.proof.sequence == account.inventory_sequence
        {
            return Some(h.clone());
        }
        None
    }

    fn unchanged(&self, target: &Path, bytes: &[u8]) -> Result<bool> {
        if !self.matches(bytes) {
            return Ok(false);
        }
        match &self.history {
            None => Ok(true),
            Some(h) => Ok(Some(h.stamp(target)?) == h.stamp),
        }
    }

    pub(crate) fn matches(&self, bytes: &[u8]) -> bool {
        self.version != 0 && self.bytes == bytes
    }

    pub(crate) fn slot(&self) -> Option<usize> {
        self.history.as_ref().map(|h| h.slot)
    }

    pub(crate) fn replace(
        &mut self,
        target: &Path,
        previous: Option<usize>,
        preview: Option<&OnceLock<Cache>>,
    ) -> Result<()> {
        use std::io::Write;
        if let Some(h) = &mut self.history {
            let saved = h
                .saved
                .as_ref()
                .context("Predict history snapshot missing")?;
            let path = h.path(target)?;
            // 只写另一槽。热基线原子替换前出现故障，旧文件及其引用仍然成对有效。
            if previous != Some(h.slot) {
                pm_archive::files::atomic_write(&path, &saved.bytes, true)?;
            }
            ensure!(
                fs::read(path)? == saved.bytes,
                "Predict account history write mismatch"
            );
            h.stamp = Some(h.stamp(target)?);
        }
        let pending = target.with_extension("pending");
        let mut file = fs::File::create(&pending)?;
        file.write_all(&self.bytes)?;
        file.sync_all()?;
        drop(file);
        // 只供迟到回报比对。目录同步和发布结果仍由 join 确认。
        if let Some(preview) = preview {
            let _ = preview.set(self.clone());
        }
        fs::rename(pending, target)?;
        Ok(())
    }

    pub(crate) fn sync(&self, target: &Path, previous: Option<usize>) -> Result<()> {
        pm_archive::files::sync_parent(target)?;
        if let Some(h) = &self.history
            && previous != Some(h.slot)
            && let Some((size, _)) = h.stamp
        {
            tracing::info!(target: "predict_execution", archived_orders=h.orders, hot_bytes=self.bytes.len(), history_bytes=size, "Predict account history rotated");
        }
        Ok(())
    }

    pub(crate) fn legacy(&self) -> Option<&[u8]> {
        (self.version == 1).then_some(&self.bytes)
    }
}

// 按市场冻结已核平订单，后续只新增或替换有变化的市场。
pub(crate) type Markets = BTreeMap<String, Arc<Market>>;
pub(crate) struct Market {
    pub(crate) last: i64,
    orders: Vec<FrozenOrder>,
}
struct FrozenOrder {
    id: String,
    order: AccountedOrder,
    created_at_ns: i64,
    gross: alloy_primitives::U256,
}
impl Market {
    pub(crate) fn append_inventory(
        &self,
        gross: &mut BTreeMap<String, alloy_primitives::U256>,
        created: &mut BTreeMap<String, i64>,
        confirmed: &mut std::collections::HashSet<(String, String)>,
    ) {
        for row in &self.orders {
            if let Some(hash) = &row.order.hash {
                let hash = hash.to_ascii_lowercase();
                gross.insert(hash.clone(), row.gross);
                created.insert(hash.clone(), row.created_at_ns);
                confirmed.extend(
                    row.order
                        .cash_entries
                        .keys()
                        .map(|id| (hash.clone(), id.clone())),
                );
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Changes {
    pub(crate) archive: Markets,
    pub(crate) reopen: BTreeSet<String>,
}

impl Changes {
    fn reset(old: &Markets) -> Self {
        Self {
            archive: Markets::new(),
            reopen: old.keys().cloned().collect(),
        }
    }
    pub(crate) fn exclude(&mut self, previous: &Markets, id: &str) {
        self.archive.remove(id);
        if previous.contains_key(id) {
            self.reopen.insert(id.to_owned());
        }
    }
}

// 一个目录至多一笔发布，析构时等写入结束再释放锁。
pub(crate) struct Writer {
    preview: Arc<OnceLock<Cache>>,
    task: Option<std::thread::JoinHandle<Result<Cache>>>,
    committed: Arc<std::sync::atomic::AtomicBool>,
}

impl Writer {
    pub(crate) fn start(
        plan: Plan,
        target: PathBuf,
        prior: Option<usize>,
        journal: fs::File,
    ) -> Result<Self> {
        let committed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = committed.clone();
        let preview = Arc::new(OnceLock::new());
        let visible = preview.clone();
        let task = std::thread::Builder::new()
            .name("predict-history".into())
            .spawn(move || {
                // 与追加日志共享同一文件。只允许在本轮全部记录持久化之后发布快照。
                journal.sync_data()?;
                let mut next = plan.encode()?;
                next.replace(&target, prior, Some(&visible))?;
                next.sync(&target, prior)?;
                done.store(true, std::sync::atomic::Ordering::Release);
                Ok(next)
            })?;
        Ok(Self {
            preview,
            task: Some(task),
            committed,
        })
    }

    pub(crate) fn matches_pending(&self, target: &Path, bytes: &[u8]) -> Result<bool> {
        match self.preview.get() {
            Some(next) => next.unchanged(target, bytes),
            None => Ok(false),
        }
    }

    pub(crate) fn finished(&self) -> bool {
        self.task
            .as_ref()
            .is_none_or(std::thread::JoinHandle::is_finished)
    }

    pub(crate) fn failed(&self) -> bool {
        self.finished() && !self.committed.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn join(&mut self) -> Result<Cache> {
        self.task
            .take()
            .context("Predict account checkpoint failed")?
            .join()
            .map_err(|_| anyhow::anyhow!("Predict account checkpoint worker panicked"))?
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if self.task.is_some()
            && let Err(error) = self.join()
        {
            tracing::error!(target: "predict_execution", %error, "Predict account checkpoint failed on shutdown");
        }
    }
}

impl AccountBaseline {
    pub(crate) fn decode(target: &Path, bytes: &[u8]) -> Result<Self> {
        let mut baseline: Self = serde_json::from_slice(bytes)?;
        ensure!(
            matches!(baseline.schema_version, 1..=4)
                && (baseline.schema_version == 4) == baseline.history.is_some(),
            "Predict account baseline history version invalid"
        );
        if let Some(h) = &mut baseline.history {
            h.stamp = Some(h.stamp(target)?);
            let bytes = fs::read(h.path(target)?)?;
            ensure!(
                pm_models::sha256(&bytes) == h.sha256,
                "Predict account history digest mismatch"
            );
            let mut history: History = serde_json::from_slice(&bytes)?;
            ensure!(
                h.orders > 0
                    && history.orders.len() == h.orders
                    && history
                        .orders
                        .keys()
                        .all(|id| !baseline.orders.contains_key(id))
                    && baseline.token_contracts.is_empty()
                    && baseline.last_inventory_adjustment.is_none()
                    && history.last_inventory_adjustment.sequence == baseline.inventory_sequence,
                "Predict account history coverage mismatch"
            );
            baseline.orders.append(&mut history.orders);
            baseline.token_contracts = history.token_contracts;
            baseline.last_inventory_adjustment = Some(history.last_inventory_adjustment);
        }
        Ok(baseline)
    }

    pub(crate) fn cache(self, bytes: Vec<u8>) -> Cache {
        Cache {
            bytes,
            version: self.schema_version,
            history: self.history,
        }
    }
}

// 仅在主线程冻结本轮明细。合并、编码和摘要都在发布者执行。
pub(crate) struct Plan {
    hot: AccountBaseline,
    previous: Option<Reference>,
    changed: Option<(Arc<Markets>, Saved)>,
}

impl Plan {
    pub(crate) fn new(
        account: &super::Account,
        state: &PredictExecutionState,
        cache: &Cache,
    ) -> Result<Self> {
        let reusable = cache.reusable(account, state);
        let split = reusable.is_some()
            || state
                .archived_markets
                .values()
                .any(|m| !m.orders.is_empty());
        let mut hot = account.baseline(state, split)?;
        let changed = if split && reusable.is_none() {
            let proof = account
                .last_inventory_adjustment
                .as_ref()
                .context("Predict inventory proof missing")?;
            ensure!(
                proof.sequence == hot.inventory_sequence,
                "Predict inventory sequence mismatch"
            );
            Some((
                state.archived_markets.clone(),
                Saved {
                    markets: Arc::downgrade(&state.archived_markets),
                    contracts: account.token_contracts.clone(),
                    proof: proof.clone(),
                    bytes: Vec::new(),
                },
            ))
        } else {
            None
        };
        hot.history = reusable;
        Ok(Self {
            hot,
            previous: cache.history.clone(),
            changed,
        })
    }

    fn merge(&self, markets: &Markets, mut saved: Saved) -> Result<Reference> {
        #[derive(Serialize)]
        struct HistoryView<'a> {
            orders: BTreeMap<&'a str, &'a AccountedOrder>,
            token_contracts: &'a BTreeMap<String, Address>,
            last_inventory_adjustment: &'a InventoryAdjustment,
        }
        let orders: BTreeMap<_, _> = markets
            .values()
            .flat_map(|m| m.orders.iter().map(|row| (row.id.as_str(), &row.order)))
            .collect();
        let count = orders.len();
        saved.bytes = serde_json::to_vec(&HistoryView {
            orders,
            token_contracts: &saved.contracts,
            last_inventory_adjustment: &saved.proof,
        })?;
        let sha256 = pm_models::sha256(&saved.bytes);
        let old = self.previous.as_ref();
        let mut reference = if let Some(h) = old.filter(|h| h.sha256 == sha256) {
            h.clone()
        } else {
            Reference {
                slot: old.map_or(0, |h| 1 - h.slot),
                sha256,
                orders: count,
                stamp: None,
                saved: None,
            }
        };
        reference.saved = Some(Arc::new(saved));
        Ok(reference)
    }

    pub(crate) fn encode(mut self) -> Result<Cache> {
        if let Some((markets, saved)) = self.changed.take() {
            self.hot.history = Some(self.merge(&markets, saved)?);
        }
        if self.hot.history.is_some() {
            self.hot.schema_version = 4;
        }
        let bytes = serde_json::to_vec(&self.hot)?;
        Ok(self.hot.cache(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn online_history_inflight_preview_requires_matching_bytes_and_history_stamp() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("predict-account-baseline.json");
        let file = root.path().join(FILES[0]);
        fs::write(&file, b"confirmed").unwrap();
        let mut reference = Reference {
            slot: 0,
            sha256: pm_models::sha256(b"confirmed"),
            orders: 1,
            stamp: None,
            saved: None,
        };
        reference.stamp = Some(reference.stamp(&path).unwrap());
        let cache = Cache {
            version: 4,
            bytes: b"new generation".to_vec(),
            history: Some(reference),
        };
        assert!(cache.unchanged(&path, b"new generation").unwrap());
        assert!(!cache.unchanged(&path, b"other generation").unwrap());
        fs::write(&file, b"modified length").unwrap();
        assert!(!cache.unchanged(&path, b"new generation").unwrap());
        fs::remove_file(file).unwrap();
        assert!(cache.unchanged(&path, b"new generation").is_err());
    }
}
