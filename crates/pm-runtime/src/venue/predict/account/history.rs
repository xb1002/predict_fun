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
    sync::Arc,
    time::SystemTime,
};

pub(crate) const FILES: [&str; 2] = [
    "predict-account-history-a.json",
    "predict-account-history-b.json",
];

pub(crate) const HOT_WINDOW_NS: i64 = 30 * 60 * 1_000_000_000;

impl super::Account {
    pub(crate) fn archive_candidates(&self, state: &PredictExecutionState) -> BTreeSet<String> {
        use crate::venue::predict::settlement::Phase;
        let Some(proof) = &self.last_inventory_adjustment else {
            return BTreeSet::new();
        };
        if !self.baseline_verified || self.projection_invalid || self.reconciliation_frozen {
            return BTreeSet::new();
        }
        let cutoff = self.updated_at_ns.saturating_sub(HOT_WINDOW_NS);
        // 按整场最近一次订单变化计算，零成交撤单也会推迟归档。
        let mut markets: BTreeSet<_> = state
            .market_activity
            .iter()
            .filter(|(id, last)| {
                **last > 0
                    && **last < cutoff
                    && state.market_tokens.get(*id).is_some_and(|tokens| {
                        tokens.iter().flatten().all(|t| {
                            self.positions.get(t).is_none_or(|q| q.is_zero())
                                && proof.target.get(t).is_none_or(|q| q.is_zero())
                                && !self.dust_differences.contains_key(t)
                        })
                    })
            })
            .map(|(id, _)| id.clone())
            .collect();
        for order in self.orders.values().filter(|o| o.status == "OPEN") {
            markets.remove(&order.market_id.to_string());
        }
        for id in proof.position_markets.values() {
            markets.remove(&id.to_string());
        }
        for hash in self
            .unresolved_orders
            .keys()
            .chain(self.external_signals.keys())
            .chain(self.external_failed.iter().map(|(hash, _)| hash))
        {
            if let Some(d) = state.record_by_hash(hash).and_then(|r| r.details.as_ref()) {
                markets.remove(&d.intent.market_id);
            }
        }
        for hash in &state.gap_checks {
            if let Some(d) = state.record_by_hash(hash).and_then(|r| r.details.as_ref())
                && d.pending_cancel
            {
                markets.remove(&d.intent.market_id);
            }
        }
        for r in state.account_records() {
            let Some(d) = &r.details else { continue };
            let market = &d.intent.market_id;
            if !markets.contains(market) {
                continue;
            }
            let verified = super::terminal(r.status)
                && !d.pending_cancel
                && !d.needs_verification(state.session_id)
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
            }
        }
        markets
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
    markets: Arc<BTreeSet<String>>,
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

#[derive(Default)]
pub(crate) struct Cache {
    bytes: Vec<u8>,
    version: u8,
    history: Option<Reference>,
}

impl Cache {
    pub(crate) fn check(&mut self, target: &Path, bytes: Vec<u8>) -> Result<()> {
        // 热文件逐字节检查。历史代在持有独占锁期间不可变，替换或修改后重新核验。
        if self.matches(&bytes) {
            match &self.history {
                None => return Ok(()),
                Some(h) if Some(h.stamp(target)?) == h.stamp => return Ok(()),
                _ => {}
            }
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
            && Arc::ptr_eq(&saved.markets, &state.archived_markets)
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

    pub(crate) fn matches(&self, bytes: &[u8]) -> bool {
        self.version != 0 && self.bytes == bytes
    }

    pub(crate) fn slot(&self) -> Option<usize> {
        self.history.as_ref().map(|h| h.slot)
    }

    pub(crate) fn replace(&mut self, target: &Path, previous: Option<usize>) -> Result<()> {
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

// 先持久化日志，再异步发布冻结的快照。一个目录至多一笔发布，析构时等写入结束再释放锁。
pub(crate) struct Writer {
    task: Option<std::thread::JoinHandle<Result<Cache>>>,
    committed: Arc<std::sync::atomic::AtomicBool>,
}

impl Writer {
    pub(crate) fn start(mut next: Cache, target: PathBuf, prior: Option<usize>) -> Result<Self> {
        let committed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = committed.clone();
        let task = std::thread::Builder::new()
            .name("predict-history".into())
            .spawn(move || {
                next.replace(&target, prior)?;
                next.sync(&target, prior)?;
                done.store(true, std::sync::atomic::Ordering::Release);
                Ok(next)
            })?;
        Ok(Self {
            task: Some(task),
            committed,
        })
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

    pub(crate) fn split_history(
        &mut self,
        account: &super::Account,
        state: &PredictExecutionState,
        previous: &Cache,
    ) -> Result<()> {
        if self.history.is_some() || state.archived_markets.is_empty() {
            return Ok(());
        }
        let orders: BTreeMap<_, _> = self
            .orders
            .extract_if(.., |id, _| {
                state.records()[id]
                    .details
                    .as_ref()
                    .is_some_and(|d| state.archived_markets.contains(&d.intent.market_id))
            })
            .collect();
        if orders.is_empty() {
            return Ok(());
        }
        let count = orders.len();
        let bytes = serde_json::to_vec(&History {
            orders,
            token_contracts: std::mem::take(&mut self.token_contracts),
            last_inventory_adjustment: self
                .last_inventory_adjustment
                .take()
                .context("Predict archive lacks inventory proof")?,
        })?;
        let sha256 = pm_models::sha256(&bytes);
        let old = previous.history.as_ref();
        let proof = account
            .last_inventory_adjustment
            .as_ref()
            .context("Predict inventory proof missing")?;
        ensure!(
            proof.sequence == self.inventory_sequence,
            "Predict inventory sequence mismatch"
        );
        self.schema_version = 4;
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
        reference.saved = Some(Arc::new(Saved {
            markets: state.archived_markets.clone(),
            contracts: account.token_contracts.clone(),
            proof: proof.clone(),
            bytes,
        }));
        self.history = Some(reference);
        Ok(())
    }
}
