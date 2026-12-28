pub(super) mod history;

use super::{
    account_stream::{AccountStreamMessage, WalletEventKind},
    execution_state::{OrderDetails, PredictExecutionState, PredictRecoveryRecord, RecoveryStatus},
    fills::{FeeAsset, FillFee, normalize_fill},
    rate_limit::RateLimited,
    rest::{PredictRest, RemoteOrder, Removal},
    rpc::PredictRpc,
};
use alloy_primitives::{Address, U256};
use anyhow::{Context, Result, ensure};
use pm_contracts::{ExecutionSnapshot, MarketContext, OrderEventStatus, OrderSide, OrderUpdate};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

const POSITION_DUST_TOLERANCE: f64 = 0.01;

pub fn within_position_dust(difference: f64) -> bool {
    difference.is_finite() && difference < POSITION_DUST_TOLERANCE
}

#[derive(Default, Clone)]
pub struct Account {
    pub ready: bool,
    pub updated_at_ns: i64,
    pub(crate) positions: HashMap<String, U256>,
    pub orders: BTreeMap<String, RemoteOrder>,
    pub collateral: U256,
    pub free_collateral: f64,
    pub external_orders: usize,
    pub settlement_count: usize,
    confirmed_settlements: Arc<HashSet<String>>,
    pub(crate) stream_connected: bool,
    pub(crate) stream_required: bool,
    pub(crate) stream_recovery_required: bool,
    pub(crate) stream_fill_recovery_required: bool,
    pub(crate) dust_differences: BTreeMap<String, f64>,
    pub(crate) reconciliation_frozen: bool,
    pub(crate) projection_invalid: bool,
    pub confirmed_fills: Vec<ConfirmedFill>,
    matches_watermark_ns: i64,
    recovery_since_ns: Option<i64>,
    pub(super) unresolved_orders: BTreeMap<String, i64>,
    pub(crate) token_contracts: Arc<BTreeMap<String, Address>>,
    inventory_sequence: u64,
    pub(crate) last_inventory_adjustment: Option<Arc<super::inventory::InventoryAdjustment>>,
    pub(crate) inventory_events: Option<Vec<super::inventory::InventoryAdjustment>>,
    pub(crate) baseline_verified: bool,
    pub(crate) external_signals: BTreeMap<String, HashSet<String>>,
    pub(crate) external_failed: HashSet<(String, String)>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConfirmedFill {
    pub settlement_id: String,
    pub order_id: String,
    pub gross_shares: String,
    pub fee_amount: String,
    pub fee_asset: FeeAsset,
    pub net_shares: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AccountBaseline {
    schema_version: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    history: Option<history::Reference>,
    timestamp_ns: i64,
    positions: HashMap<String, U256>,
    collateral: U256,
    orders: BTreeMap<String, AccountedOrder>,
    #[serde(default)]
    matches_watermark_ns: i64,
    #[serde(default)]
    recovery_since_ns: Option<i64>,
    #[serde(default)]
    unresolved_orders: BTreeMap<String, i64>,
    #[serde(default)]
    observed_orders: BTreeMap<String, RemoteOrder>,
    #[serde(default)]
    token_contracts: BTreeMap<String, Address>,
    #[serde(default)]
    inventory_sequence: u64,
    #[serde(default)]
    last_inventory_adjustment: Option<super::inventory::InventoryAdjustment>,
    #[serde(default)]
    baseline_verified: bool,
    #[serde(default)]
    external_signals: BTreeMap<String, HashSet<String>>,
    #[serde(default)]
    external_failed: HashSet<(String, String)>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AccountedOrder {
    hash: Option<String>,
    net: U256,
    confirmed_ids: BTreeSet<String>,
    #[serde(default)]
    cash_entries: BTreeMap<String, super::settlement::Entry>,
}

impl AccountedOrder {
    fn capture(r: &PredictRecoveryRecord, d: &OrderDetails) -> Result<(String, Self)> {
        Ok((
            r.client_order_id.clone(),
            Self {
                hash: r.order_hash.clone(),
                net: net_filled(d)?,
                confirmed_ids: d.applied_settlement_ids.iter().cloned().collect(),
                cash_entries: d
                    .settlements
                    .iter()
                    .filter(|(_, e)| e.phase == super::settlement::Phase::Confirmed)
                    .map(|(id, e)| (id.clone(), e.clone()))
                    .collect(),
            },
        ))
    }
}

impl Account {
    pub(crate) fn baseline(
        &self,
        state: &PredictExecutionState,
        hot_only: bool,
    ) -> Result<AccountBaseline> {
        let mut orders = BTreeMap::new();
        for r in state.projected_records(!hot_only) {
            if let Some(d) = &r.details {
                let (id, order) = AccountedOrder::capture(r, d)?;
                orders.insert(id, order);
            }
        }
        Ok(AccountBaseline {
            schema_version: 3,
            timestamp_ns: self.updated_at_ns,
            positions: self.positions.clone(),
            collateral: self.collateral,
            orders,
            matches_watermark_ns: self.matches_watermark_ns,
            recovery_since_ns: self.recovery_since_ns,
            unresolved_orders: self.unresolved_orders.clone(),
            observed_orders: self.orders.clone(),
            token_contracts: if hot_only {
                BTreeMap::new()
            } else {
                self.token_contracts.as_ref().clone()
            },
            inventory_sequence: self.inventory_sequence,
            last_inventory_adjustment: if hot_only {
                None
            } else {
                self.last_inventory_adjustment.as_deref().cloned()
            },
            history: None,
            baseline_verified: self.baseline_verified,
            external_signals: self.external_signals.clone(),
            external_failed: self.external_failed.clone(),
        })
    }

    pub(crate) fn restore_baseline(&mut self, state: &PredictExecutionState) -> Result<()> {
        let Some(baseline) = state.load_account_baseline()? else {
            ensure!(
                !state
                    .records()
                    .values()
                    .filter_map(|r| r.details.as_ref())
                    .any(|d| d.fee_rate_bps.is_some() || !d.settlements.is_empty()),
                "Predict settlement journal requires account baseline; cannot infer REST coverage"
            );
            return Ok(());
        };
        ensure!(
            matches!(baseline.schema_version, 1..=4) && baseline.timestamp_ns > 0,
            "Predict account baseline invalid"
        );
        for (id, old) in &baseline.orders {
            ensure!(
                state
                    .records()
                    .get(id)
                    .is_some_and(|r| r.order_hash == old.hash),
                "Predict baseline order identity changed"
            );
        }
        self.positions = baseline.positions;
        self.collateral = baseline.collateral;
        let mut position_deltas = Vec::new();
        let mut cash_deltas = Vec::new();
        for r in state.records().values() {
            let Some(d) = &r.details else { continue };
            let old = baseline.orders.get(&r.client_order_id);
            let before = old.map_or(U256::ZERO, |o| o.net);
            let after = net_filled(d)?;
            let side = if after >= before {
                d.intent.side
            } else if d.intent.side == OrderSide::Buy {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            position_deltas.push((&d.token_id, side, after.abs_diff(before)));
            for (id, entry) in &d.settlements {
                let before_cash = if let Some(previous) = old.and_then(|o| o.cash_entries.get(id)) {
                    settlement_cash(d.intent.side, previous)?
                } else if old.is_some_and(|o| o.confirmed_ids.contains(id)) {
                    ensure!(
                        entry.phase == super::settlement::Phase::Confirmed,
                        "Predict legacy cash coverage requires explicit reconciliation"
                    );
                    settlement_cash(d.intent.side, entry)?
                } else {
                    U256::ZERO
                };
                let after_cash = settlement_cash(d.intent.side, entry)?;
                let debit = (after_cash >= before_cash) == (d.intent.side == OrderSide::Buy);
                cash_deltas.push((debit, after_cash.abs_diff(before_cash)));
            }
            ensure!(
                d.applied_settlement_ids
                    .iter()
                    .all(|id| old.is_some_and(|o| o.confirmed_ids.contains(id))
                        || d.settlements.contains_key(id)),
                "Predict legacy recovery changed after baseline; requires explicit reconciliation"
            );
        }
        // 恢复的是累计差额；订单 ID 的字典序不代表买卖发生顺序。
        for side in [OrderSide::Buy, OrderSide::Sell] {
            for (token, direction, quantity) in &position_deltas {
                if *direction == side {
                    self.apply_local_fill(token, side, *quantity)?;
                }
            }
        }
        for debit in [false, true] {
            for (direction, amount) in &cash_deltas {
                if *direction == debit {
                    self.collateral = if debit {
                        self.collateral.checked_sub(*amount)
                    } else {
                        self.collateral.checked_add(*amount)
                    }
                    .context("Predict recovered cash correction exceeds collateral")?;
                }
            }
        }
        self.updated_at_ns = baseline.timestamp_ns;
        self.matches_watermark_ns = baseline.matches_watermark_ns;
        self.recovery_since_ns = Some(baseline.recovery_since_ns.unwrap_or(baseline.timestamp_ns));
        self.unresolved_orders = baseline.unresolved_orders;
        self.orders = baseline.observed_orders;
        self.token_contracts = Arc::new(baseline.token_contracts);
        self.inventory_sequence = baseline.inventory_sequence;
        self.last_inventory_adjustment = baseline.last_inventory_adjustment.map(Arc::new);
        self.baseline_verified = baseline.baseline_verified;
        self.external_signals = baseline.external_signals;
        self.external_failed = baseline.external_failed;
        self.stream_fill_recovery_required = true;
        self.recompute_available(state)?;
        self.ready = false;
        Ok(())
    }

    pub(super) fn register_token_contract(&mut self, token: String, contract: Address) {
        if self.token_contracts.get(&token) != Some(&contract) {
            Arc::make_mut(&mut self.token_contracts).insert(token, contract);
        }
    }

    pub(crate) fn freeze(&mut self) {
        self.ready = false;
        self.stream_fill_recovery_required = true;
        self.stream_recovery_required = true;
        self.recovery_since_ns.get_or_insert(self.updated_at_ns);
    }

    pub(crate) fn matches_after_ms(&self, state: &PredictExecutionState) -> Option<i64> {
        let mut lower = self.matches_watermark_ns;
        if lower == 0 {
            return None;
        }
        for start in self
            .unresolved_orders
            .values()
            .copied()
            .chain(self.recovery_since_ns)
        {
            lower = lower.min(start);
        }
        for record in state.active_records() {
            let Some(d) = &record.details else { continue };
            if matches!(
                record.status,
                RecoveryStatus::Unknown | RecoveryStatus::Prepared | RecoveryStatus::Submitted
            ) || d
                .settlements
                .values()
                .any(|e| e.phase == super::settlement::Phase::Provisional)
            {
                lower = lower.min(d.created_at_ns);
            }
        }
        Some((lower / 1_000_000 - 60_000).max(0))
    }

    pub(crate) fn apply_transition(
        &mut self,
        previous: &PredictRecoveryRecord,
        next: &PredictRecoveryRecord,
        id: &str,
    ) -> Result<()> {
        let old = previous
            .details
            .as_ref()
            .context("Predict old details missing")?;
        let d = next
            .details
            .as_ref()
            .context("Predict new details missing")?;
        let before = net_filled(old)?;
        let after = net_filled(d)?;
        let current = self
            .positions
            .get(&d.token_id)
            .copied()
            .unwrap_or(U256::ZERO);
        let adding = (after >= before) == (d.intent.side == OrderSide::Buy);
        let delta = after.abs_diff(before);
        let position = if adding {
            current.checked_add(delta)
        } else {
            current.checked_sub(delta)
        }
        .context("Predict position correction exceeds available shares")?;
        let entry = &d.settlements[id];
        let mut collateral = self.collateral;
        let old_cash = old
            .settlements
            .get(id)
            .map(|e| settlement_cash(d.intent.side, e))
            .transpose()?
            .unwrap_or_default();
        let new_cash = settlement_cash(d.intent.side, entry)?;
        let debit = (new_cash >= old_cash) == (d.intent.side == OrderSide::Buy);
        collateral = if debit {
            collateral.checked_sub(new_cash.abs_diff(old_cash))
        } else {
            collateral.checked_add(new_cash.abs_diff(old_cash))
        }
        .context("Predict cash correction exceeds available collateral")?;
        self.positions.insert(d.token_id.clone(), position);
        self.collateral = collateral;
        Ok(())
    }

    pub(crate) fn recompute_available(&mut self, state: &PredictExecutionState) -> Result<()> {
        self.recompute_after(state, None)
    }

    pub(crate) fn recompute_after(
        &mut self,
        state: &PredictExecutionState,
        next: Option<&PredictRecoveryRecord>,
    ) -> Result<()> {
        use super::settlement::Phase;
        let mut reserved = U256::ZERO;
        // 迟到成交可能重新占用已经退出活跃集合的订单，候选记录必须恰好计算一次。
        for r in state
            .active_records()
            .filter(|r| next.is_none_or(|n| n.client_order_id != r.client_order_id))
            .chain(next)
        {
            let Some(d) = &r.details else { continue };
            if d.intent.side != OrderSide::Buy {
                if d.needs_verification(state.session_id) {
                    for entry in d
                        .settlements
                        .values()
                        .filter(|e| e.phase == Phase::Confirmed)
                    {
                        reserved = reserved
                            .checked_add(settlement_cash(d.intent.side, entry)?)
                            .context("Predict quarantined proceeds reservation overflow")?;
                    }
                }
                continue;
            }
            if !terminal(r.status) || d.needs_verification(state.session_id) {
                let total = integer(&d.taker_amount)?;
                let remaining = total
                    .checked_sub(integer(&d.filled_wei)?)
                    .context("Predict gross exceeds size")?;
                let amount = integer(&d.maker_amount)?
                    .checked_mul(remaining)
                    .and_then(|v| v.checked_add(total - U256::from(1)))
                    .context("Predict reservation overflow")?
                    / total;
                reserved = reserved
                    .checked_add(amount)
                    .context("Predict reservation overflow")?;
            }
            for entry in d
                .settlements
                .values()
                .filter(|e| e.phase == Phase::Provisional && e.fact.is_some())
            {
                reserved = reserved
                    .checked_add(
                        entry
                            .fact
                            .as_ref()
                            .context("Predict provisional value missing")?
                            .value,
                    )
                    .context("Predict provisional reservation overflow")?;
            }
        }
        for (hash, order) in &self.orders {
            if state.record_by_hash(hash).is_some() || order.status != "OPEN" || order.side() != 0 {
                continue;
            }
            let amount = integer(&order.amount)?;
            let remaining = remaining(order)?;
            let value = integer(order.maker_amount())?
                .checked_mul(remaining)
                .and_then(|v| v.checked_add(amount - U256::from(1)))
                .context("Predict external reservation overflow")?
                / amount;
            reserved = reserved
                .checked_add(value)
                .context("Predict external reservations overflow")?;
        }
        // 补单已占用余额时，旧单的迟到成交仍须入账。资金不足就停开并撤回在途报价，
        // 由现有账户核对流程恢复，不能把有效的逐笔成交当作无效证据。
        if reserved > self.collateral
            && state.active_records().any(|r| {
                !terminal(r.status) && r.details.as_ref().is_some_and(|d| d.intent.post_only)
            })
        {
            self.free_collateral = 0.;
            self.freeze();
            self.reconciliation_frozen = true;
            return Ok(());
        }
        self.free_collateral = units(
            self.collateral
                .checked_sub(reserved)
                .context("Predict reservations exceed collateral")?,
        )?;
        Ok(())
    }

    pub(crate) fn fresh(&self, now: i64) -> bool {
        self.ready
            && now >= self.updated_at_ns
            && now - self.updated_at_ns <= 120_000_000_000
            && (!self.stream_required || self.stream_connected)
            && !self.stream_recovery_required
            && !self.projection_invalid
    }

    fn reconcile_positions(
        &mut self,
        remote: HashMap<String, U256>,
        state: &PredictExecutionState,
        provisional: bool,
        compare: bool,
    ) -> Result<()> {
        let mut differences = BTreeMap::new();
        let mut discrepancy = false;
        if compare {
            for token in self.positions.keys().chain(remote.keys()) {
                let local = self.positions.get(token).copied().unwrap_or_default();
                let remote = remote.get(token).copied().unwrap_or_default();
                let mut buys = U256::ZERO;
                let mut sells = U256::ZERO;
                for d in state
                    .active_records()
                    .filter_map(|r| r.details.as_ref())
                    .filter(|d| &d.token_id == token)
                {
                    for e in d
                        .settlements
                        .values()
                        .filter(|e| e.phase == super::settlement::Phase::Provisional)
                    {
                        let total = if d.intent.side == OrderSide::Buy {
                            &mut buys
                        } else {
                            &mut sells
                        };
                        *total = total
                            .checked_add(e.net)
                            .context("Predict provisional coverage overflow")?;
                    }
                }
                // 仅接受原快照或按已知逐笔暂记集合解释的快照，绝不覆盖本地后再叠加。
                let covered = remote.checked_add(buys).and_then(|v| v.checked_sub(sells));
                if local == remote || covered == Some(local) {
                    continue;
                }
                let delta = local.abs_diff(remote);
                if delta >= U256::from(10_000_000_000_000_000u64) {
                    discrepancy = true;
                } else if delta > U256::ZERO {
                    differences.insert(token.clone(), units(delta)?);
                }
            }
        }
        if !provisional && self.updated_at_ns == 0 {
            self.positions = remote;
        }
        self.dust_differences = differences;
        self.reconciliation_frozen = discrepancy;
        Ok(())
    }

    pub fn stream_connected(&self) -> bool {
        self.stream_connected
    }

    pub fn stream_required(&self) -> bool {
        self.stream_required
    }

    pub fn stream_recovery_required(&self) -> bool {
        self.stream_recovery_required
    }

    pub fn positions_for_diagnostics(&self) -> BTreeMap<String, String> {
        self.positions
            .iter()
            .map(|(token, amount)| (token.clone(), amount.to_string()))
            .collect()
    }

    pub fn apply_local_fill(
        &mut self,
        token_id: &str,
        side: OrderSide,
        quantity: U256,
    ) -> Result<()> {
        let current = self.positions.get(token_id).copied().unwrap_or(U256::ZERO);
        let next = match side {
            OrderSide::Buy => current
                .checked_add(quantity)
                .ok_or_else(|| anyhow::anyhow!("Predict local position overflow"))?,
            OrderSide::Sell => current
                .checked_sub(quantity)
                .ok_or_else(|| anyhow::anyhow!("Predict local sell exceeds position"))?,
        };
        if next == U256::ZERO {
            self.positions.remove(token_id);
        } else {
            self.positions.insert(token_id.to_owned(), next);
        }
        Ok(())
    }

    pub fn apply_stream_message(&mut self, message: AccountStreamMessage) {
        match message {
            AccountStreamMessage::Connected => {
                self.stream_connected = true;
                tracing::info!(target: "predict_execution", account_stream = "connected");
            }
            AccountStreamMessage::Disconnected | AccountStreamMessage::InvalidPayload => {
                self.stream_connected = false;
                self.stream_recovery_required = true;
                self.ready = false;
                self.stream_fill_recovery_required = true;
                self.recovery_since_ns.get_or_insert(self.updated_at_ns);
                tracing::warn!(target: "predict_execution", account_stream = "recovery_required");
            }
            AccountStreamMessage::Event(event) => match event.kind {
                WalletEventKind::OrderTransactionSuccess => {
                    self.stream_connected = true;
                    if event.settlement().is_none() {
                        self.stream_fill_recovery_required = true;
                        self.stream_recovery_required = true;
                        self.ready = false;
                        tracing::warn!(target: "predict_execution", account_stream = "settlement_fields_missing");
                        return;
                    }
                    if let Some(id) = event.event_id.or(event.transaction_hash) {
                        Arc::make_mut(&mut self.confirmed_settlements).insert(id);
                        self.settlement_count = self.confirmed_settlements.len();
                    } else {
                        self.stream_fill_recovery_required = true;
                        self.stream_recovery_required = true;
                        self.ready = false;
                        tracing::warn!(target: "predict_execution", account_stream = "settlement_identity_missing");
                    }
                }
                WalletEventKind::OrderTransactionSubmitted
                | WalletEventKind::OrderMarketMatchPlan
                | WalletEventKind::OrderTransactionFailed
                | WalletEventKind::OrderAccepted
                | WalletEventKind::OrderNotAccepted
                | WalletEventKind::OrderExpired
                | WalletEventKind::OrderCancelled => {}
                WalletEventKind::OrderTransactionUnknown => {
                    self.stream_recovery_required = true;
                    self.ready = false;
                    tracing::warn!(target: "predict_execution", account_stream = "unknown_event");
                }
            },
        }
    }

    pub(super) fn record_confirmation(&mut self, id: &str) {
        self.stream_connected = true;
        Arc::make_mut(&mut self.confirmed_settlements).insert(id.into());
        self.settlement_count = self.confirmed_settlements.len();
    }

    pub async fn refresh(
        &mut self,
        rest: &PredictRest,
        rpc: &PredictRpc,
        wallet: Address,
        state: &mut PredictExecutionState,
        now: i64,
    ) -> Result<Vec<OrderUpdate>> {
        self.ready = false;
        let request = super::recovery::ReadRequest::new(self, state)?;
        let data = request.read(rest.clone(), rpc.clone(), wallet).await?;
        self.apply_refresh(data, wallet, state, now)
    }

    pub(crate) fn apply_refresh(
        &mut self,
        data: super::recovery::ReadSnapshot,
        wallet: Address,
        state: &mut PredictExecutionState,
        now: i64,
    ) -> Result<Vec<OrderUpdate>> {
        let super::recovery::ReadSnapshot {
            open,
            positions: authoritative_positions,
            matches,
            remote: remote_orders,
            approvals,
            collateral,
            pending,
            proof,
            failed,
            external_gross: _,
            external_unverified: _,
        } = data;
        self.ready = false;
        if self.updated_at_ns > 0 {
            state.ensure_account_baseline(self)?;
        }
        for record in approvals {
            state.append_transaction(record)?;
        }
        validate_retired_matches(state, &matches, &failed)?;
        ensure!(
            !open.iter().any(|o| state
                .id_by_hash(o.hash())
                .is_some_and(|id| state.retired.contains_key(&id))),
            "Predict retired order reopened; reconciliation required"
        );
        let settlements = parse_settlements(&matches)?;
        // 一次撮合可命中多档。逐个订单去重，只有已入账的成交才算处理完毕。
        let mut changed_orders = HashMap::<String, BTreeSet<&str>>::new();
        for (hash, _) in &failed {
            changed_orders.entry(hash.to_ascii_lowercase()).or_default();
        }
        for row in &matches {
            let id = row["settlementId"].as_str().unwrap_or_default();
            let makers = row["makers"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("Predict match makers missing"))?;
            for party in makers.iter().chain(std::iter::once(&row["taker"])) {
                let hash = party["hash"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Predict matched order hash missing"))?;
                ensure!(
                    hash.parse::<alloy_primitives::B256>().is_ok(),
                    "Predict matched order hash invalid"
                );
                if let Some(record) = state.record_by_hash(hash)
                    && !record
                        .details
                        .as_ref()
                        .and_then(|d| d.settlements.get(id))
                        .is_some_and(|e| {
                            e.phase == super::settlement::Phase::Confirmed
                                && e.evidence.verified == Some(e.phase)
                                && e.evidence.quarantine.is_none()
                        })
                {
                    changed_orders
                        .entry(hash.to_ascii_lowercase())
                        .or_default()
                        .insert(id);
                }
            }
        }
        let mut orders = BTreeMap::new();
        let mut external = 0;
        for order in open {
            remaining(&order)?;
            ensure!(
                order.maker().eq_ignore_ascii_case(&wallet.to_string()),
                "Predict foreign account order"
            );
            ensure!(
                orders
                    .insert(order.hash().to_ascii_lowercase(), order.clone())
                    .is_none(),
                "Predict duplicate open order"
            );
            if state.record_by_hash(order.hash()).is_none() {
                external += 1;
            }
        }
        // 空撤单可能被迟到的 REST 成交重新命中。只复制要更新的记录，保持日志顺序。
        let mut ids: BTreeSet<_> = state
            .recovery_records(self.updated_at_ns == 0, self.stream_fill_recovery_required)
            .filter(|r| {
                self.updated_at_ns == 0
                    || !terminal(r.status)
                    || r.needs_match_recovery(state.session_id)
            })
            .map(|r| r.client_order_id.clone())
            .collect();
        ids.extend(
            changed_orders
                .keys()
                .chain(remote_orders.keys())
                .chain(orders.keys())
                .filter_map(|h| state.id_by_hash(h)),
        );
        let mut updates = Vec::new();
        let mut unresolved_remote_fill = pending;
        for id in ids {
            let Some(record) = state.records().get(&id).cloned() else {
                continue;
            };
            let Some(hash) = record.order_hash.as_deref() else {
                continue;
            };
            // 成交列表可能先于订单详情更新，已撤单也要保留这次复核。
            let changed = changed_orders.get(&hash.to_ascii_lowercase());
            let late_ids =
                changed.filter(|ids| record.status == RecoveryStatus::Canceled && !ids.is_empty());
            let needs_match_recovery = self.stream_fill_recovery_required
                || late_ids.is_some()
                || record.needs_match_recovery(state.session_id);
            if self.updated_at_ns > 0
                && terminal(record.status)
                && changed.is_none()
                && !needs_match_recovery
            {
                continue;
            }
            let Some(details) = record.details.as_ref() else {
                ensure!(
                    matches!(
                        record.status,
                        RecoveryStatus::Rejected
                            | RecoveryStatus::Canceled
                            | RecoveryStatus::Filled
                            | RecoveryStatus::Expired
                    ),
                    "Predict legacy active record lacks order details"
                );
                continue;
            };
            let remote = if let Some(order) = orders.get(&hash.to_ascii_lowercase()) {
                Some(order.clone())
            } else {
                remote_orders
                    .get(&hash.to_ascii_lowercase())
                    .cloned()
                    .flatten()
            };
            let staged = details.fee_rate_bps.is_some() || !details.settlements.is_empty();
            if staged {
                ensure!(
                    !details.settlements.is_empty() || details.applied_settlement_ids.is_empty(),
                    "Predict legacy cumulative fills have no settlement stages; explicit coverage reconciliation required"
                );
                // 先校验远端身份，再允许 journal 与账户发生变化。
                if let Some(order) = &remote {
                    apply_remote(&record, order, wallet, now)?;
                }
            }
            let mut late_fills = None;
            if staged && let Some(ids) = late_ids {
                if let Some(order) = &remote {
                    late_fills = recover_match_fills(
                        &matches,
                        hash,
                        details.intent.side,
                        Some(integer(&order.amount_filled)?),
                    )?
                    .filter(|fills| {
                        details
                            .applied_settlement_ids
                            .iter()
                            .all(|id| fills.iter().any(|f| &f.settlement_id == id))
                    });
                }
                if late_fills.is_none() {
                    // 记录未核平的成交 ID，下一轮流水短暂缺行也不能清除待核实状态。
                    let mut current = record.clone();
                    for &id in ids {
                        let pending = if details.settlements.contains_key(id) {
                            ""
                        } else {
                            id
                        };
                        let (next, update) = super::settlement::quarantine(
                            &current,
                            pending,
                            "canceled order awaiting complete venue matches",
                            state.session_id,
                            now,
                        )?;
                        if next != current {
                            self.projection_invalid = true;
                            state.append(&next)?;
                            updates.push(update);
                            current = next;
                        }
                    }
                    unresolved_remote_fill = true;
                    self.unresolved_orders
                        .entry(hash.to_ascii_lowercase())
                        .or_insert(details.created_at_ns);
                    continue;
                }
            }
            if let Some(order) = remote {
                let remote_gross = integer(&order.amount_filled)?;
                let previous_gross = integer(&details.filled_wei)?;
                if staged {
                    let mut current = record.clone();
                    for (_, id) in failed.iter().filter(|(h, _)| h.eq_ignore_ascii_case(hash)) {
                        let details = current.details.as_ref().expect("record details");
                        let event = super::settlement::Event {
                            source: super::settlement::Source::Venue,
                            session: 0,
                            timestamp_ns: None,
                            settlement_id: id.clone(),
                            order_id: order.id.clone(),
                            order_hash: hash.into(),
                            side: details.intent.side,
                            phase: super::settlement::Phase::Failed,
                            fact: None,
                            fee: None,
                        };
                        if let Some((next, update)) =
                            super::settlement::reduce(&current, &event, now)?
                        {
                            self.projection_invalid = true;
                            let mut candidate = self.clone();
                            candidate.apply_transition(&current, &next, id)?;
                            candidate.recompute_after(state, Some(&next))?;
                            state.append(&next)?;
                            *self = candidate;
                            updates.push(update);
                            current = next;
                        }
                    }
                    let mut coverage_complete = false;
                    if needs_match_recovery || remote_gross > previous_gross {
                        let fills = match late_fills {
                            Some(fills) => Some(fills),
                            None => {
                                recover_match_fills(&matches, hash, order_side(&record)?, None)?
                            }
                        };
                        if let Some(fills) = fills {
                            let settled = fills.iter().try_fold(U256::ZERO, |sum, f| {
                                sum.checked_add(f.gross_shares)
                                    .context("Predict venue gross overflow")
                            })?;
                            coverage_complete = settled == remote_gross;
                            // 新编号可能替换了已暂记的满成；冲正证据到齐前保留原仓位并等待复核。
                            let waiting_for_reversal = order.status == "FILLED"
                                && details.intent.post_only
                                && current
                                    .details
                                    .as_ref()
                                    .expect("record details")
                                    .settlements
                                    .iter()
                                    .any(|(id, e)| {
                                        e.phase == super::settlement::Phase::Provisional
                                            && e.evidence.verified.is_none()
                                            && e.fact
                                                .as_ref()
                                                .is_some_and(|fact| fact.gross == remote_gross)
                                            && !fills.iter().any(|f| f.settlement_id == *id)
                                    });
                            if settled < remote_gross && !waiting_for_reversal {
                                let (next, update) = super::settlement::quarantine(
                                    &current,
                                    "",
                                    "venue settled gross lacks complete match coverage",
                                    state.session_id,
                                    now,
                                )?;
                                if next != current {
                                    state.append(&next)?;
                                    updates.push(update);
                                }
                                current = next;
                                unresolved_remote_fill = true;
                            }
                            let fills = if settled > remote_gross || waiting_for_reversal {
                                let (next, update) = super::settlement::quarantine(
                                    &current,
                                    "",
                                    "venue matches contradict settled order gross",
                                    state.session_id,
                                    now,
                                )?;
                                self.projection_invalid = true;
                                if next != current {
                                    state.append(&next)?;
                                    updates.push(update);
                                }
                                current = next;
                                unresolved_remote_fill = true;
                                Vec::new()
                            } else {
                                fills
                            };
                            for fill in fills {
                                let details = current.details.as_ref().expect("record details");
                                let known = details
                                    .settlements
                                    .get(&fill.settlement_id)
                                    .and_then(|e| e.fact.clone());
                                let fact = fill.fact.or(known);
                                // 断流可能漏掉全部 WS 证据，仅在整单数量闭合时采用交易所的逐笔时间。
                                let timestamp_ns = details
                                    .settlements
                                    .get(&fill.settlement_id)
                                    .and_then(|e| e.economic_at_ns)
                                    .or_else(|| {
                                        fill.executed_at_ns.filter(|t| {
                                            coverage_complete
                                                && (details.created_at_ns..=now).contains(t)
                                        })
                                    });
                                if fact.is_none() || timestamp_ns.is_none() {
                                    let (next, update) = super::settlement::quarantine(
                                        &current,
                                        &fill.settlement_id,
                                        "venue evidence lacks execution facts or economic time",
                                        state.session_id,
                                        now,
                                    )?;
                                    self.projection_invalid = true;
                                    if next != current {
                                        state.append(&next)?;
                                        updates.push(update);
                                    }
                                    current = next;
                                    unresolved_remote_fill = true;
                                    continue;
                                }
                                let event = super::settlement::Event {
                                    source: super::settlement::Source::Venue,
                                    session: 0,
                                    timestamp_ns,
                                    settlement_id: fill.settlement_id,
                                    order_id: order.id.clone(),
                                    order_hash: hash.to_owned(),
                                    side: details.intent.side,
                                    phase: super::settlement::Phase::Confirmed,
                                    fact,
                                    fee: Some(fill.fee),
                                };
                                if let Some((next, update)) =
                                    super::settlement::reduce(&current, &event, now)?
                                {
                                    self.projection_invalid = true;
                                    let mut candidate = self.clone();
                                    if self.updated_at_ns > 0 {
                                        candidate.apply_transition(
                                            &current,
                                            &next,
                                            &event.settlement_id,
                                        )?;
                                        candidate.recompute_after(state, Some(&next))?;
                                    }
                                    state.append(&next)?;
                                    *self = candidate;
                                    updates.push(update);
                                    current = next;
                                }
                            }
                        } else {
                            let (next, update) = super::settlement::quarantine(
                                &current,
                                "",
                                "venue match coverage is incomplete or contradictory",
                                state.session_id,
                                now,
                            )?;
                            self.projection_invalid = true;
                            if next != current {
                                state.append(&next)?;
                                updates.push(update);
                            }
                            current = next;
                            unresolved_remote_fill = true;
                        }
                    }
                    if remote_gross > integer(&current.details.as_ref().unwrap().filled_wei)? {
                        let (next, update) = super::settlement::quarantine(
                            &current,
                            "",
                            "venue settled gross lacks complete execution evidence",
                            state.session_id,
                            now,
                        )?;
                        self.projection_invalid = true;
                        if next != current {
                            state.append(&next)?;
                            updates.push(update);
                        }
                        current = next;
                    }
                    let can_resolve = coverage_complete
                        && current.details.as_ref().is_some_and(|d| {
                            integer(&d.filled_wei).ok() == Some(remote_gross)
                                && d.settlements.values().all(|e| {
                                    // 已核实失败的撮合不计入成交量，也不应阻塞同一订单的其他成交。
                                    e.evidence.quarantine.is_none()
                                        && e.phase != super::settlement::Phase::Provisional
                                        && e.evidence.verified == Some(e.phase)
                                })
                        });
                    if can_resolve
                        && current
                            .details
                            .as_ref()
                            .unwrap()
                            .verification_required
                            .is_some()
                    {
                        current.details.as_mut().unwrap().verification_required = None;
                        self.projection_invalid = true;
                        state.append(&current)?;
                    }
                    let details = current.details.as_ref().expect("record details");
                    let unresolved = remote_gross > integer(&details.filled_wei)?
                        || details.needs_verification(state.session_id);
                    unresolved_remote_fill |= unresolved;
                    if unresolved {
                        self.unresolved_orders
                            .entry(hash.to_ascii_lowercase())
                            .or_insert(details.created_at_ns);
                    } else {
                        self.unresolved_orders.remove(&hash.to_ascii_lowercase());
                    }
                    if let Some((next, update)) = apply_remote(&current, &order, wallet, now)? {
                        self.projection_invalid = true;
                        state.append(&next)?;
                        updates.push(update);
                    }
                    continue;
                }
                let recover_fills = self.stream_fill_recovery_required
                    || (remote_gross > U256::ZERO
                        && (record
                            .details
                            .as_ref()
                            .is_some_and(|details| details.applied_settlement_ids.is_empty())
                            || remote_gross > previous_gross));
                let remote_update = apply_remote(&record, &order, wallet, now)?;
                let mut next = remote_update
                    .as_ref()
                    .map(|(next, _)| next.clone())
                    .unwrap_or_else(|| record.clone());
                let mut update = remote_update.map(|(_, update)| update);
                let mut recovered = false;
                if recover_fills {
                    let details = next
                        .details
                        .as_mut()
                        .context("Predict order details missing during match recovery")?;
                    let gross = remote_gross;
                    if let Some(fills) =
                        recover_match_fills(&matches, hash, details.intent.side, Some(gross))?
                    {
                        let mut net = U256::ZERO;
                        let mut fill_ids = Vec::with_capacity(fills.len());
                        for fill in &fills {
                            let normalized =
                                normalize_fill(details.intent.side, fill.gross_shares, fill.fee)?;
                            net = net.checked_add(normalized.net_outcome_shares).ok_or_else(
                                || anyhow::anyhow!("Predict recovered net fill overflow"),
                            )?;
                            fill_ids.push(fill.settlement_id.clone());
                            if !self
                                .confirmed_fills
                                .iter()
                                .any(|old| old.settlement_id == fill.settlement_id)
                            {
                                self.confirmed_fills.push(ConfirmedFill {
                                    settlement_id: fill.settlement_id.clone(),
                                    order_id: order.id.clone(),
                                    gross_shares: fill.gross_shares.to_string(),
                                    fee_amount: fill.fee.amount.to_string(),
                                    fee_asset: fill.fee.asset,
                                    net_shares: normalized.net_outcome_shares.to_string(),
                                });
                            }
                        }
                        recovered = details.filled_wei != order.amount_filled
                            || details.net_filled_wei != net.to_string()
                            || details.applied_settlement_ids != fill_ids;
                        details.order_id = Some(order.id.clone());
                        details.filled_wei = order.amount_filled.clone();
                        details.net_filled_wei = net.to_string();
                        details.applied_settlement_ids = fill_ids;
                        if recovered {
                            update = Some(OrderUpdate {
                                market_id: details.intent.market_id.clone(),
                                instrument_id: details.intent.instrument_id.clone(),
                                client_order_id: record.client_order_id.clone(),
                                status: details.order_status,
                                ts_event_ns: now,
                                ts_init_ns: now,
                                filled_quantity: units(net)?,
                                fill_correction: None,
                                average_fill_price: None,
                                reason: String::new(),
                            });
                        }
                    } else if gross > U256::ZERO {
                        unresolved_remote_fill = true;
                    }
                }
                if let Some(mut update) = update {
                    if self.stream_required && unresolved_remote_fill && !recovered {
                        update.filled_quantity = 0.0;
                    }
                    self.projection_invalid = true;
                    state.append(&next)?;
                    updates.push(update);
                } else if recovered {
                    self.projection_invalid = true;
                    state.append(&next)?;
                }
            } else {
                if late_ids.is_some() {
                    let (next, update) = super::settlement::quarantine(
                        &record,
                        "",
                        "matched canceled order missing venue details",
                        state.session_id,
                        now,
                    )?;
                    if next != record {
                        self.projection_invalid = true;
                        state.append(&next)?;
                        updates.push(update);
                    }
                }
                if !terminal(record.status)
                    || late_ids.is_some()
                    || record.needs_match_recovery(state.session_id)
                {
                    unresolved_remote_fill = true;
                    self.unresolved_orders
                        .entry(hash.to_ascii_lowercase())
                        .or_insert(
                            record
                                .details
                                .as_ref()
                                .expect("record details")
                                .created_at_ns,
                        );
                }
            }
        }
        let pending_approval = state.transactions().values().any(|r| {
            !matches!(
                r.status,
                super::execution_state::TransactionStatus::Confirmed
                    | super::execution_state::TransactionStatus::Failed
            )
        });
        let unknown = state.active_records().any(|r| {
            matches!(
                r.status,
                RecoveryStatus::Unknown | RecoveryStatus::Prepared | RecoveryStatus::Submitted
            )
        });
        let provisional = state
            .active_records()
            .filter_map(|r| r.details.as_ref())
            .any(|d| {
                d.settlements
                    .values()
                    .any(|e| e.phase == super::settlement::Phase::Provisional)
            });
        let remote_for_adjustment = authoritative_positions.clone();
        self.reconcile_positions(
            authoritative_positions,
            state,
            provisional,
            self.updated_at_ns > 0,
        )?;
        self.orders = orders;
        if !provisional && self.updated_at_ns == 0 {
            self.collateral = collateral;
        }
        if !provisional && !unresolved_remote_fill && !unknown {
            if let Some(proof) = proof {
                ensure!(
                    proof.account == wallet
                        && proof.positions.iter().all(|(token, value)| *value
                            == remote_for_adjustment
                                .get(token)
                                .copied()
                                .unwrap_or_default()),
                    "Predict inventory proof identity mismatch"
                );
                let mut candidate = self.clone();
                let old = self.positions.clone();
                for (token, balance) in &proof.positions {
                    let local = self.positions.get(token).copied().unwrap_or_default();
                    if local.abs_diff(*balance) >= U256::from(10_000_000_000_000_000u64) {
                        candidate.positions.insert(token.clone(), *balance);
                    }
                }
                candidate.collateral = proof.collateral;
                candidate.token_contracts = Arc::new(proof.contracts);
                candidate.inventory_sequence = candidate
                    .inventory_sequence
                    .checked_add(1)
                    .context("Predict inventory sequence overflow")?;
                candidate.last_inventory_adjustment =
                    Some(Arc::new(super::inventory::InventoryAdjustment {
                        sequence: candidate.inventory_sequence,
                        account: wallet,
                        block: proof.block,
                        previous: old,
                        target: candidate.positions.clone(),
                        previous_collateral: self.collateral,
                        target_collateral: candidate.collateral,
                        reason: "venue_external".into(),
                        covered_settlements: proof.covered_settlements,
                        covered_external_fills: proof.covered_external_fills,
                        zero_payout_balances: proof.zero_payout_balances,
                        position_markets: proof.position_markets,
                    }));
                candidate.updated_at_ns = now;
                if let (Some(events), Some(adjustment)) = (
                    &mut candidate.inventory_events,
                    &candidate.last_inventory_adjustment,
                ) {
                    events.push(adjustment.as_ref().clone());
                }
                candidate.reconciliation_frozen = false;
                candidate.baseline_verified = true;
                candidate.external_signals.clear();
                candidate.recompute_available(state)?;
                state.save_account_baseline(&candidate)?;
                *self = candidate;
                tracing::info!(target: "predict_execution", inventory_adjustment = ?self.last_inventory_adjustment,
                    "verified external inventory persisted");
            } else if self.collateral != collateral {
                self.reconciliation_frozen = true;
            }
        }
        // REST 暂时查不到的本地订单仍可能成交，和日常派发共用同一套资金预留。
        self.recompute_available(state)?;
        self.external_orders = external;
        if !pending {
            self.external_signals.retain(|_, ids| !ids.is_empty());
        }
        Arc::make_mut(&mut self.confirmed_settlements).extend(settlements);
        self.settlement_count = self.confirmed_settlements.len();
        if !self.dust_differences.is_empty() {
            tracing::info!(
                target: "predict_execution",
                reconciliation = "dust_tolerated",
                differences = ?self.dust_differences
            );
        }
        if self.reconciliation_frozen {
            tracing::warn!(target: "predict_execution", reconciliation = "position_discrepancy");
        }
        self.updated_at_ns = now;
        self.matches_watermark_ns = now;
        if !unresolved_remote_fill && !unknown {
            self.recovery_since_ns = None;
        }
        self.stream_fill_recovery_required = unresolved_remote_fill;
        self.stream_recovery_required = false;
        self.ready = !pending
            && self.external_signals.values().all(HashSet::is_empty)
            && self.baseline_verified
            && !pending_approval
            && (!self.stream_required || self.stream_connected)
            && !self.stream_recovery_required;
        self.projection_invalid = false;
        self.ready &= !self.reconciliation_frozen;
        Ok(updates)
    }

    pub fn snapshot(
        &self,
        context: &MarketContext,
        tokens: [U256; 2],
        state: &PredictExecutionState,
        now: i64,
    ) -> Result<ExecutionSnapshot> {
        let positions = tokens.map(|token| {
            self.positions
                .get(&token.to_string())
                .copied()
                .unwrap_or(U256::ZERO)
        });
        let mut pending = [0.; 2];
        let mut rollback = [0.; 2];
        let mut reduce = [0.; 2];
        let mut pending_close = false;
        let mut opening_allowed = self.fresh(now);
        for record in state.active_records() {
            let Some(d) = &record.details else { continue };
            if d.intent.market_id != context.market_id {
                continue;
            }
            opening_allowed &= !d.needs_verification(state.session_id);
            let index = if d.intent.outcome == pm_contracts::Outcome::Yes {
                0
            } else {
                1
            };
            // 临时成交已计入仓位，即使整单已撮合也不能据此释放反向额度。
            let risk = if d.intent.side == OrderSide::Buy {
                1 - index
            } else {
                index
            };
            for entry in d.settlements.values() {
                if entry.phase == super::settlement::Phase::Provisional {
                    rollback[risk] += units(entry.net)?;
                }
            }
            if terminal(record.status) {
                continue;
            }
            let remaining = (d.intent.quantity - units(integer(&d.filled_wei)?)?).max(0.);
            if d.intent.side == OrderSide::Buy {
                pending[index] += remaining;
            } else {
                reduce[index] += remaining;
                pending_close = true;
            }
        }
        for (hash, order) in &self.orders {
            if state.record_by_hash(hash).is_some()
                || order.status != "OPEN"
                || order.market_id.to_string() != context.market_id
            {
                continue;
            }
            let Some(index) = tokens
                .iter()
                .position(|t| t.to_string() == order.token_id())
            else {
                continue;
            };
            let quantity = units(remaining(order)?)?;
            if order.side() == 0 {
                pending[index] += quantity;
            } else {
                reduce[index] += quantity;
                pending_close = true;
            }
        }
        Ok(ExecutionSnapshot {
            timestamp_ns: now,
            market_id: context.market_id.clone(),
            yes_position_qty: units(positions[0])?,
            no_position_qty: units(positions[1])?,
            unpaired_max_cost: unpaired_max_cost(positions, state.market_fills(&context.market_id)),
            pending_yes_qty: pending[0],
            pending_no_qty: pending[1],
            rollback_yes_qty: rollback[0],
            rollback_no_qty: rollback[1],
            free_collateral: self.free_collateral,
            opening_allowed,
            pending_close,
            pending_reduce_yes_qty: reduce[0],
            pending_reduce_no_qty: reduce[1],
        })
    }

    pub fn begin_cancel(
        &mut self,
        state: &mut PredictExecutionState,
        id: &str,
        now: i64,
    ) -> Result<Option<pm_contracts::ExecutionCommandUpdate>> {
        let mut record = state
            .records()
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("Predict cancel id unknown"))?
            .clone();
        if terminal(record.status) {
            return Ok(None);
        }
        let d = record
            .details
            .as_mut()
            .context("Predict cancel order details missing")?;
        d.pending_cancel = true;
        let Some(order_id) = d.order_id.clone() else {
            record.updated_at_ns = now;
            state.append(&record)?;
            return Ok(None);
        };
        d.execution_evidence.cancel_attempts = d
            .execution_evidence
            .cancel_attempts
            .checked_add(1)
            .context("Predict cancel attempt overflow")?;
        d.execution_evidence.cancel_dispatched_ns = Some(now);
        let requested = pm_contracts::ExecutionCommandUpdate {
            venue: pm_contracts::auxiliary::Venue::Predict,
            market_id: d.intent.market_id.clone(),
            instrument_id: d.intent.instrument_id.clone(),
            client_order_id: id.into(),
            venue_order_id: Some(order_id),
            operation: pm_contracts::ExecutionOperation::Cancel,
            result: pm_contracts::ExecutionCommandResult::Requested,
            reason: String::new(),
            source: "rest".into(),
            ts_init_ns: now,
            attempt: Some(d.execution_evidence.cancel_attempts),
            not_before_ns: d
                .execution_evidence
                .lock_received_ns
                .zip(d.execution_evidence.lock_delay_ns)
                .and_then(|(received, delay)| {
                    i64::try_from(delay)
                        .ok()
                        .and_then(|delay| received.checked_add(delay))
                }),
            venue_details: d.execution_evidence.venue_details.clone(),
        };
        d.execution_evidence.last_command = Some(requested.clone());
        record.updated_at_ns = now;
        state.append(&record)?;
        Ok(Some(requested))
    }

    pub fn finish_cancel(
        &mut self,
        state: &mut PredictExecutionState,
        mut command: pm_contracts::ExecutionCommandUpdate,
        removal: Result<Removal, &anyhow::Error>,
        now: i64,
    ) -> Result<(pm_contracts::ExecutionCommandUpdate, Option<OrderUpdate>)> {
        command.ts_init_ns = now;
        let mut record = state
            .records()
            .get(&command.client_order_id)
            .context("Predict cancel response identity missing")?
            .clone();
        let d = record
            .details
            .as_mut()
            .context("Predict cancel response details missing")?;
        ensure!(
            d.order_id == command.venue_order_id,
            "Predict cancel response identity mismatch"
        );
        use pm_contracts::ExecutionCommandResult::{OutcomeUnknown, Rejected, Succeeded};
        let (result, reason) = match removal {
            Ok(Removal::Locked) => (Rejected, "locked"),
            Err(error) if error.is::<RateLimited>() => (Rejected, "predict_rate_limit"),
            Ok(Removal::Removed) if d.intent.post_only => (Succeeded, "removed"),
            Ok(Removal::Removed) => (OutcomeUnknown, "removed_pending_terminal"),
            Ok(Removal::Noop) => (OutcomeUnknown, "noop_pending_terminal"),
            _ => (OutcomeUnknown, "unknown"),
        };
        command.result = result;
        command.reason = reason.into();
        // 迟到的旧请求回报只作观测，不改变当前撤单和订单终态。
        if d.execution_evidence.cancel_attempts != command.attempt.unwrap_or_default() {
            return Ok((command, None));
        }
        d.execution_evidence.last_command = Some(command.clone());
        record.updated_at_ns = now;
        if result == Succeeded && d.pending_cancel && !terminal(record.status) {
            // 移除只终止挂单余量，保留累计成交、订单身份和结算记录供迟到回报使用。
            d.pending_cancel = false;
            d.order_status = OrderEventStatus::Canceled;
            record.status = RecoveryStatus::Canceled;
            let mut update = super::settlement::order_update(&record, now)?;
            update.reason = "removed".into();
            self.projection_invalid = true;
            state.append_control(&record)?;
            self.recompute_available(state)?;
            self.projection_invalid = false;
            return Ok((command, Some(update)));
        }
        state.append(&record)?;
        Ok((command, None))
    }

    pub async fn cancel(
        &mut self,
        rest: &PredictRest,
        state: &mut PredictExecutionState,
        id: &str,
        _wallet: Address,
        now: i64,
    ) -> Result<Option<OrderUpdate>> {
        let Some(command) = self.begin_cancel(state, id, now)? else {
            return Ok(None);
        };
        let result = rest
            .remove(command.venue_order_id.as_deref().expect("cancel venue id"))
            .await;
        let (_, update) = self.finish_cancel(
            state,
            command,
            result.as_ref().copied(),
            pm_market_data::time::now_ns(),
        )?;
        result?;
        Ok(update)
    }
}

fn remaining(order: &RemoteOrder) -> Result<U256> {
    let total = integer(&order.amount)?;
    ensure!(
        total > U256::ZERO
            && total
                == integer(if order.side() == 0 {
                    order.taker_amount()
                } else {
                    order.maker_amount()
                })?,
        "Predict external signed amount mismatch"
    );
    total
        .checked_sub(integer(&order.amount_filled)?)
        .context("Predict external fill exceeds size")
}

pub fn terminal(status: RecoveryStatus) -> bool {
    matches!(
        status,
        RecoveryStatus::Rejected
            | RecoveryStatus::Canceled
            | RecoveryStatus::Filled
            | RecoveryStatus::Expired
    )
}

fn order_side(record: &PredictRecoveryRecord) -> Result<OrderSide> {
    Ok(record
        .details
        .as_ref()
        .context("Predict order details missing")?
        .intent
        .side)
}

pub(crate) fn settlement_cash(side: OrderSide, entry: &super::settlement::Entry) -> Result<U256> {
    if entry.phase != super::settlement::Phase::Confirmed {
        return Ok(U256::ZERO);
    }
    let value = entry
        .fact
        .as_ref()
        .context("Predict confirmed value missing")?
        .value;
    let fee = entry.actual_fee.context("Predict confirmed fee missing")?;
    let fee = if fee.asset == FeeAsset::Collateral {
        fee.amount
    } else {
        U256::ZERO
    };
    if side == OrderSide::Buy {
        value.checked_add(fee)
    } else {
        value.checked_sub(fee)
    }
    .context("Predict invalid settlement cash effect")
}

pub fn apply_remote(
    record: &PredictRecoveryRecord,
    remote: &RemoteOrder,
    wallet: Address,
    now: i64,
) -> Result<Option<(PredictRecoveryRecord, OrderUpdate)>> {
    let mut next = record.clone();
    let details = next
        .details
        .as_mut()
        .ok_or_else(|| anyhow::anyhow!("Predict order details missing"))?;
    ensure!(
        remote.maker().eq_ignore_ascii_case(&wallet.to_string())
            && remote.signer().eq_ignore_ascii_case(&wallet.to_string())
            && details.maker_amount == remote.maker_amount()
            && details.taker_amount == remote.taker_amount()
            && record
                .order_hash
                .as_deref()
                .is_some_and(|h| h.eq_ignore_ascii_case(remote.hash()))
            && details.intent.market_id == remote.market_id.to_string()
            && details.token_id == remote.token_id()
            && remote.side()
                == if details.intent.side == OrderSide::Buy {
                    0
                } else {
                    1
                },
        "Predict order reconciliation identity mismatch"
    );
    let filled = integer(&remote.amount_filled)?;
    let previous = integer(&details.filled_wei)?;
    let amount = integer(&remote.amount)?;
    ensure!(
        filled <= amount
            && (units(amount)? - details.intent.quantity).abs() <= 1e-8
            && amount
                == integer(if details.intent.side == OrderSide::Buy {
                    &details.taker_amount
                } else {
                    &details.maker_amount
                })?,
        "Predict remote amount exceeds intent"
    );
    let market = details.intent.order_kind == pm_contracts::OrderKind::Market;
    let ioc = details.intent.time_in_force == pm_contracts::TimeInForce::Ioc;
    let known = filled.max(previous);
    if remote.status == "FILLED" && filled != amount {
        // MARKET 的 FILLED 表示撮合结束；amountFilled 可仍等待结算索引更新。
        if market && (known == U256::ZERO || (!ioc && known < amount)) {
            return Ok(None);
        }
        // 逐笔向下取整时，N 笔的累计尾差小于 N wei。保留原有 1 wei 兼容，
        // 仅在逐笔确认总量与本地和远端完全一致时接受终态，不补齐尾差。
        let rounding = details.settlements.len().saturating_sub(1).max(1);
        if !market && details.intent.post_only && amount - filled <= U256::from(rounding) {
            use super::settlement::Phase;
            let confirmed = details
                .settlements
                .values()
                .try_fold(U256::ZERO, |sum, entry| {
                    if entry.phase != Phase::Confirmed
                        || entry.evidence.verified != Some(Phase::Confirmed)
                        || entry.evidence.quarantine.is_some()
                    {
                        return None;
                    }
                    sum.checked_add(entry.fact.as_ref()?.gross)
                });
            if filled == U256::ZERO || previous != filled || confirmed != Some(filled) {
                return Ok(None);
            }
        } else {
            ensure!(
                market && (ioc || known == amount),
                "Predict filled order amount inconsistent"
            );
        }
    }
    if filled < previous && details.settlements.is_empty() {
        return Ok(None);
    }
    if terminal(record.status)
        && filled == previous
        && !details
            .settlements
            .values()
            .any(|entry| entry.phase == super::settlement::Phase::Failed)
    {
        return Ok(None);
    }
    let status = match remote.status.as_str() {
        "OPEN" if filled.max(previous) > U256::ZERO => OrderEventStatus::PartiallyFilled,
        "OPEN" => OrderEventStatus::Accepted,
        "FILLED" if market && ioc && known < amount => OrderEventStatus::Canceled,
        "FILLED" => OrderEventStatus::Filled,
        "CANCELLED" => OrderEventStatus::Canceled,
        "EXPIRED" => OrderEventStatus::Expired,
        "INVALIDATED" => OrderEventStatus::Rejected,
        _ => anyhow::bail!("Predict remote order status unsupported"),
    };
    if terminal(record.status)
        && !matches!(
            status,
            OrderEventStatus::Filled
                | OrderEventStatus::Canceled
                | OrderEventStatus::Expired
                | OrderEventStatus::Rejected
        )
    {
        return Ok(None);
    }
    if details.order_id.as_deref() == Some(&remote.id)
        && (details.fee_rate_bps.is_some() || details.filled_wei == remote.amount_filled)
        && details.order_status == status
        && (remote.status != "OPEN" || details.execution_evidence.accepted_source.is_some())
    {
        return Ok(None);
    }
    details.order_id = Some(remote.id.clone());
    if remote.status == "OPEN" {
        details.execution_evidence.accepted_source = Some("rest_open".into());
        details.execution_evidence.execution_semantics_version = Some(2);
        details.execution_evidence.accepted_at_ns.get_or_insert(now);
    }
    if details.fee_rate_bps.is_none() && details.settlements.is_empty() {
        details.filled_wei = remote.amount_filled.clone();
    }
    details.order_status = status;
    next.status = match status {
        OrderEventStatus::Filled => RecoveryStatus::Filled,
        OrderEventStatus::Canceled => RecoveryStatus::Canceled,
        OrderEventStatus::Expired => RecoveryStatus::Expired,
        OrderEventStatus::Rejected => RecoveryStatus::Rejected,
        _ => RecoveryStatus::Accepted,
    };
    if terminal(next.status) {
        details.pending_cancel = false;
    }
    next.updated_at_ns = now;
    let update = OrderUpdate {
        market_id: details.intent.market_id.clone(),
        instrument_id: details.intent.instrument_id.clone(),
        client_order_id: record.client_order_id.clone(),
        status,
        ts_event_ns: now,
        ts_init_ns: now,
        filled_quantity: units(net_filled(details)?)?,
        fill_correction: None,
        average_fill_price: None,
        reason: String::new(),
    };
    Ok(Some((next, update)))
}

pub struct SettlementFill {
    pub settlement_id: String,
    pub order_id: String,
    pub side: OrderSide,
    pub gross_shares: U256,
    pub fee: FillFee,
    pub status: OrderEventStatus,
}

pub fn apply_settlement(
    record: &PredictRecoveryRecord,
    fill: &SettlementFill,
    now: i64,
) -> Result<Option<(PredictRecoveryRecord, OrderUpdate)>> {
    let mut next = record.clone();
    let details = next
        .details
        .as_mut()
        .ok_or_else(|| anyhow::anyhow!("Predict order details missing"))?;
    ensure!(
        record.order_hash.is_some()
            && !fill.settlement_id.is_empty()
            && !fill.order_id.is_empty()
            && fill.side == details.intent.side,
        "Predict settlement identity invalid"
    );
    ensure!(
        details
            .order_id
            .as_deref()
            .is_none_or(|id| id == fill.order_id),
        "Predict settlement order identity mismatch"
    );
    if details
        .applied_settlement_ids
        .iter()
        .any(|id| id == &fill.settlement_id)
    {
        return Ok(None);
    }
    let normalized = normalize_fill(fill.side, fill.gross_shares, fill.fee)?;
    let gross = integer(&details.filled_wei)?
        .checked_add(normalized.gross_outcome_shares)
        .ok_or_else(|| anyhow::anyhow!("Predict gross fill overflow"))?;
    let net_previous = if details.net_filled_wei.is_empty() {
        U256::ZERO
    } else {
        integer(&details.net_filled_wei)?
    };
    let net = net_previous
        .checked_add(normalized.net_outcome_shares)
        .ok_or_else(|| anyhow::anyhow!("Predict net fill overflow"))?;
    let amount = integer(if fill.side == OrderSide::Buy {
        &details.taker_amount
    } else {
        &details.maker_amount
    })?;
    ensure!(
        gross <= amount,
        "Predict gross settlement exceeds order amount"
    );
    ensure!(
        normalized.net_outcome_shares > U256::ZERO || normalized.gross_outcome_shares == U256::ZERO,
        "Predict zero net settlement"
    );
    details.order_id = Some(fill.order_id.clone());
    details.filled_wei = gross.to_string();
    details.net_filled_wei = net.to_string();
    details
        .applied_settlement_ids
        .push(fill.settlement_id.clone());
    details.order_status = fill.status;
    next.status = match fill.status {
        OrderEventStatus::Filled => RecoveryStatus::Filled,
        OrderEventStatus::Canceled => RecoveryStatus::Canceled,
        OrderEventStatus::Expired => RecoveryStatus::Expired,
        OrderEventStatus::Rejected => RecoveryStatus::Rejected,
        _ => RecoveryStatus::Accepted,
    };
    next.updated_at_ns = now;
    let market_id = details.intent.market_id.clone();
    let instrument_id = details.intent.instrument_id.clone();
    let update = OrderUpdate {
        market_id,
        instrument_id,
        client_order_id: record.client_order_id.clone(),
        status: fill.status,
        ts_event_ns: now,
        ts_init_ns: now,
        filled_quantity: units(net)?,
        fill_correction: None,
        average_fill_price: None,
        reason: String::new(),
    };
    Ok(Some((next, update)))
}

// 只买 YES/NO 时，FIFO 配对后余下的恰好是多仓一侧最近买入的净仓数量。
fn unpaired_max_cost<'a>(
    positions: [U256; 2],
    fills: impl Iterator<Item = &'a OrderDetails>,
) -> Option<f64> {
    if positions[0] == positions[1] {
        return None;
    }
    let long = usize::from(positions[1] > positions[0]);
    let mut left = positions[long] - positions[1 - long];
    let mut totals = [U256::ZERO; 2];
    let mut buys = Vec::new();
    for d in fills {
        let side = usize::from(d.intent.outcome == pm_contracts::Outcome::No);
        for (id, entry) in &d.settlements {
            if entry.phase == super::settlement::Phase::Failed || entry.net.is_zero() {
                continue;
            }
            if d.intent.side != OrderSide::Buy {
                return None;
            }
            totals[side] = totals[side].checked_add(entry.net)?;
            if side == long {
                buys.push(((entry.economic_at_ns?, d.created_at_ns, id), entry));
            }
        }
    }
    // 不用均价或报价替代外部持仓、旧日志缺失的成交成本。
    if positions != totals {
        return None;
    }
    buys.sort_unstable_by_key(|(key, _)| *key);
    let mut highest = 0.0_f64;
    for (_, entry) in buys.into_iter().rev() {
        let fact = entry.fact.as_ref()?;
        let fee = entry.actual_fee.or(entry.estimated_fee)?;
        let paid = if fee.asset == FeeAsset::Collateral {
            fact.value.checked_add(fee.amount)?
        } else {
            fact.value
        };
        let cost = units(paid).ok()? / units(entry.net).ok()?;
        highest = highest.max(cost);
        if entry.net >= left {
            return Some(highest);
        }
        left -= entry.net;
    }
    None
}

pub(crate) fn net_filled(details: &OrderDetails) -> Result<U256> {
    if details.net_filled_wei.is_empty() {
        Ok(U256::ZERO)
    } else {
        integer(&details.net_filled_wei)
    }
}

pub(crate) fn parse_positions(rows: &[Value]) -> Result<HashMap<String, U256>> {
    let mut positions = HashMap::new();
    let mut ids = HashSet::new();
    for row in rows {
        let id = row["id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Predict position id missing"))?;
        let token = row["outcome"]["onChainId"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Predict position token missing"))?;
        let amount = row["amount"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Predict position amount missing"))?;
        integer(token)?;
        let amount = integer(amount)?;
        ensure!(
            ids.insert(id) && positions.insert(token.into(), amount).is_none(),
            "Predict duplicate position"
        );
    }
    Ok(positions)
}

pub(crate) fn parse_settlements(rows: &[Value]) -> Result<HashSet<String>> {
    let mut hashes = HashSet::new();
    for row in rows {
        let hash = row["transactionHash"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Predict settlement hash missing"))?;
        ensure!(
            hash.parse::<alloy_primitives::B256>().is_ok(),
            "Predict settlement hash invalid"
        );
        hashes.insert(hash.to_ascii_lowercase());
    }
    Ok(hashes)
}

fn validate_retired_matches(
    state: &PredictExecutionState,
    rows: &[Value],
    failed: &[(String, String)],
) -> Result<()> {
    if state.retired.is_empty() {
        return Ok(());
    }
    let ids: BTreeSet<_> = rows
        .iter()
        .flat_map(|row| {
            row["makers"]
                .as_array()
                .into_iter()
                .flatten()
                .chain(std::iter::once(&row["taker"]))
        })
        .filter_map(|party| party["hash"].as_str())
        .chain(failed.iter().map(|(hash, _)| hash.as_str()))
        .filter_map(|hash| state.id_by_hash(hash))
        .collect();
    for old in ids.iter().filter_map(|id| state.retired.get(id)) {
        // 逐行核验，不能让同一响应中的冲突重复被 settlement ID 去重吞掉。
        for row in rows {
            let fills =
                recover_match_fills(std::slice::from_ref(row), &old.order_hash, old.side, None)
                    .context("Predict retired REST invalid")?
                    .context("Predict retired REST facts incomplete")?;
            for fill in fills {
                let entry = old
                    .settlements
                    .get(&fill.settlement_id)
                    .context("Predict retired REST new settlement")?;
                ensure!(fill.fact.is_some(), "Predict retired REST price missing");
                super::compaction::check_entry(
                    entry,
                    super::settlement::Phase::Confirmed,
                    fill.fact.as_ref(),
                    Some(fill.fee),
                )?;
            }
        }
        for (_, id) in failed
            .iter()
            .filter(|(h, _)| h.eq_ignore_ascii_case(&old.order_hash))
        {
            let entry = old
                .settlements
                .get(id)
                .context("Predict retired REST unknown failed settlement")?;
            super::compaction::check_entry(entry, super::settlement::Phase::Failed, None, None)?;
        }
    }
    Ok(())
}

#[derive(PartialEq)]
struct RecoveredMatchFill {
    settlement_id: String,
    gross_shares: U256,
    executed_at_ns: Option<i64>,
    fee: FillFee,
    fact: Option<super::settlement::Fact>,
}

// 只允许冲正一条未核实的分笔。其余成交必须和交易所全单明细一致。
pub(super) fn can_reverse_disputed_fill(
    rows: &[Value],
    hash: &str,
    details: &OrderDetails,
    order: &RemoteOrder,
    disputed_id: &str,
) -> Result<bool> {
    use super::settlement::Phase;
    let gross = integer(&order.amount_filled)?;
    let Some(fills) = recover_match_fills(rows, hash, details.intent.side, Some(gross))? else {
        return Ok(false);
    };
    if order.status == "FILLED" {
        // 满成后换号重撮：失败的暂记与新编号必须逐项一致，不能用任意新成交覆盖旧仓。
        let [fill] = fills.as_slice() else {
            return Ok(false);
        };
        let replacement = details.settlements.get(&fill.settlement_id);
        return Ok(details.order_status == OrderEventStatus::Filled
            && order.amount == order.amount_filled
            && details.filled_wei == order.amount_filled
            && details.applied_settlement_ids.is_empty()
            && details.settlements.len() == 1 + usize::from(replacement.is_some())
            && replacement.is_none_or(|e| {
                e.phase == Phase::Provisional
                    && e.fact.is_none()
                    && e.net.is_zero()
                    && e.evidence.verified.is_none()
                    && e.evidence.reported_terminal != Some(Phase::Failed)
            })
            && fill.fee.amount.is_zero()
            && fill.fact.as_ref().is_some_and(|f| f.is_maker)
            && fill.fact.as_ref()
                == details
                    .settlements
                    .get(disputed_id)
                    .and_then(|e| e.fact.as_ref())
            && replacement
                .and_then(|e| e.economic_at_ns)
                .or(fill.executed_at_ns)
                .is_some_and(|t| {
                    (details.created_at_ns..=pm_market_data::time::now_ns()).contains(&t)
                }));
    }
    Ok(order.status == "CANCELLED"
        && details.order_status == OrderEventStatus::Canceled
        && details.settlements.len() == details.applied_settlement_ids.len() + 1
        && fills.len() == details.applied_settlement_ids.len()
        && fills.iter().all(|fill| {
            details.applied_settlement_ids.contains(&fill.settlement_id)
                && details
                    .settlements
                    .get(&fill.settlement_id)
                    .is_some_and(|entry| {
                        entry.phase == super::settlement::Phase::Confirmed
                            && entry.evidence.verified == Some(entry.phase)
                            && entry.evidence.quarantine.is_none()
                            && fill.fact.is_some()
                            && entry.fact == fill.fact
                            && entry.actual_fee == Some(fill.fee)
                    })
        }))
}

fn recover_match_fills(
    rows: &[Value],
    order_hash: &str,
    side: OrderSide,
    expected_gross: Option<U256>,
) -> Result<Option<Vec<RecoveredMatchFill>>> {
    let mut fills = Vec::new();
    let mut seen = BTreeMap::new();
    let mut gross = U256::ZERO;
    for row in rows {
        let mut parties = Vec::new();
        if let Some(taker) = row.get("taker") {
            parties.push((taker, false));
        }
        if let Some(makers) = row.get("makers").and_then(Value::as_array) {
            parties.extend(makers.iter().map(|p| (p, true)));
        }
        let matched: Vec<_> = parties
            .into_iter()
            .filter(|(party, _)| {
                party["hash"]
                    .as_str()
                    .is_some_and(|hash| hash.eq_ignore_ascii_case(order_hash))
            })
            .collect();
        ensure!(matched.len() <= 1, "Predict match repeats an order party");
        let Some(&(party, is_maker)) = matched.first() else {
            continue;
        };
        let settlement_id = row.get("settlementId").and_then(Value::as_str);
        let Some(settlement_id) = settlement_id.filter(|id| !id.is_empty()) else {
            return Ok(None);
        };
        let settlement_id = settlement_id.to_owned();
        let Some(quote_type) = party["quoteType"].as_str() else {
            return Ok(None);
        };
        let match_side = if quote_type.eq_ignore_ascii_case("bid") {
            OrderSide::Buy
        } else if quote_type.eq_ignore_ascii_case("ask") {
            OrderSide::Sell
        } else {
            return Ok(None);
        };
        ensure!(match_side == side, "Predict match side mismatch");
        let Some(amount) = party["amount"].as_str() else {
            return Ok(None);
        };
        let gross_shares = integer(amount)?;
        ensure!(gross_shares > U256::ZERO, "Predict match amount is zero");
        let fee = &party["fee"];
        let Some(fee_amount) = fee["amount"].as_str() else {
            return Ok(None);
        };
        let fee_amount = integer(fee_amount)?;
        let Some(fee_type) = fee["type"].as_str() else {
            return Ok(None);
        };
        let fee_asset = match fee_type.to_ascii_uppercase().as_str() {
            "SHARES" => FeeAsset::Shares,
            "COLLATERAL" => FeeAsset::Collateral,
            _ => return Ok(None),
        };
        // 一笔吃单可跨价位和结果，priceExecuted 是吃单均价。
        let price = if is_maker {
            Some(integer(
                party["price"]
                    .as_str()
                    .context("Predict maker price missing")?,
            )?)
        } else {
            row["priceExecuted"].as_str().and_then(|p| integer(p).ok())
        };
        let fill = RecoveredMatchFill {
            settlement_id,
            gross_shares,
            executed_at_ns: row["executedAt"]
                .as_str()
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                .and_then(|t| t.timestamp_nanos_opt())
                .filter(|t| *t > 0),
            fee: FillFee {
                amount: fee_amount,
                asset: fee_asset,
            },
            fact: price.and_then(|price| {
                gross_shares
                    .checked_mul(price)
                    .map(|v| super::settlement::Fact {
                        gross: gross_shares,
                        price,
                        value: v / U256::from(1_000_000_000_000_000_000u64),
                        is_maker,
                    })
            }),
        };
        if let Some(previous) = seen.get(&fill.settlement_id) {
            if &fills[*previous] != &fill {
                return Ok(None);
            }
            continue;
        }
        gross = gross
            .checked_add(gross_shares)
            .context("Predict match gross overflow")?;
        seen.insert(fill.settlement_id.clone(), fills.len());
        fills.push(fill);
    }
    if expected_gross.is_some_and(|expected| gross != expected) {
        return Ok(None);
    }
    Ok(Some(fills))
}

pub fn integer(value: &str) -> Result<U256> {
    ensure!(
        !value.is_empty() && value.len() <= 78 && value.bytes().all(|c| c.is_ascii_digit()),
        "Predict amount invalid"
    );
    value
        .parse()
        .map_err(|_| anyhow::anyhow!("Predict amount overflow"))
}
pub fn units(value: U256) -> Result<f64> {
    let v = value.to_string().parse::<f64>()? / 1e18;
    ensure!(v.is_finite(), "Predict amount nonfinite");
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::super::execution_state::OrderDetails;
    use super::*;
    use serde_json::json;
    fn record() -> PredictRecoveryRecord {
        let intent=serde_json::from_value(json!({"market_id":"123","instrument_id":"yes","outcome":"YES","side":"BUY","order_kind":"LIMIT",
            "time_in_force":"GTC","quantity":10.,"quantity_unit":"BASE","limit_price":0.4,"post_only":false,"position_effect":"OPEN_OR_INCREASE",
            "valid_until_ns":null,"reason":"fixture"})).unwrap();
        PredictRecoveryRecord {
            schema_version: 1,
            updated_at_ns: 1,
            client_order_id: "c-1".into(),
            order_hash: Some(format!("0x{}", "ab".repeat(32))),
            status: RecoveryStatus::Accepted,
            details: Some(OrderDetails {
                execution_evidence: Default::default(),
                submitted_session: 0,
                approval_scope: vec![],
                verification_required: None,
                intent,
                token_id: "123".into(),
                maker_amount: "4000000000000000000".into(),
                taker_amount: "10000000000000000000".into(),
                created_at_ns: 1,
                order_id: Some("1".into()),
                filled_wei: "0".into(),
                net_filled_wei: "0".into(),
                applied_settlement_ids: vec![],
                fee_rate_bps: Some(200),
                settlements: Default::default(),
                order_status: OrderEventStatus::Accepted,
                pending_cancel: true,
                rejection_reason: None,
            }),
        }
    }
    fn remote(status: &str, filled: &str) -> RemoteOrder {
        RemoteOrder::parse(remote_value(status, filled)).unwrap()
    }
    fn remote_value(status: &str, filled: &str) -> Value {
        json!({"id":"1","marketId":123,"amount":"10000000000000000000","amountFilled":filled,"status":status,
            "order":{"hash":format!("0x{}","ab".repeat(32)),"maker":"0x0000000000000000000000000000000000000001","signer":"0x0000000000000000000000000000000000000001",
                "tokenId":"123","side":0,"makerAmount":"4000000000000000000","takerAmount":"10000000000000000000"}})
    }

    fn remote_account(status: &str, filled: &str, wallet: Address) -> Value {
        let mut value = remote_value(status, filled);
        value["order"]["maker"] = wallet.to_string().into();
        value["order"]["signer"] = wallet.to_string().into();
        value
    }

    #[test]
    fn settlement_is_applied_once_and_ledger_value_is_net() {
        let record = record();
        let fill = SettlementFill {
            settlement_id: "settlement-1".into(),
            order_id: "1".into(),
            side: OrderSide::Buy,
            gross_shares: U256::from(3_000_000_000_000_000_000_u128),
            fee: FillFee {
                amount: U256::from(100_000_000_000_000_000_u128),
                asset: super::super::fills::FeeAsset::Shares,
            },
            status: OrderEventStatus::PartiallyFilled,
        };
        let (next, update) = apply_settlement(&record, &fill, 2).unwrap().unwrap();
        assert_eq!(
            next.details.as_ref().unwrap().filled_wei,
            "3000000000000000000"
        );
        assert_eq!(
            next.details.as_ref().unwrap().net_filled_wei,
            "2900000000000000000"
        );
        assert_eq!(update.filled_quantity, 2.9);
        assert!(apply_settlement(&next, &fill, 3).unwrap().is_none());
    }

    #[test]
    fn pairing_uses_unmatched_fifo_lots_after_late_fills_and_rollbacks() {
        use super::super::settlement::{Event, Fact, Phase, Source, reduce};
        let one = U256::from(1_000_000_000_000_000_000u64);
        let lot = |side, time, cents: u64| {
            let mut order = record();
            order.details.as_mut().unwrap().intent.outcome = side;
            let price = one * U256::from(cents) / U256::from(100);
            let event = Event {
                source: Source::Stream,
                session: 1,
                timestamp_ns: Some(time),
                settlement_id: time.to_string(),
                order_id: "1".into(),
                order_hash: order.order_hash.clone().unwrap(),
                side: OrderSide::Buy,
                phase: Phase::Provisional,
                fee: None,
                fact: Some(Fact {
                    gross: one,
                    price,
                    value: price,
                    is_maker: true,
                }),
            };
            reduce(&order, &event, time)
                .unwrap()
                .unwrap()
                .0
                .details
                .unwrap()
        };
        use pm_contracts::Outcome::{No, Yes};
        let early = lot(Yes, 1, 76);
        let mid = lot(Yes, 2, 53);
        let late = lot(Yes, 3, 28);
        let mut opposite = lot(No, 4, 23);
        let all = [&late, &opposite, &early, &mid];
        let three = one * U256::from(3);
        assert_eq!(unpaired_max_cost([three, one], all.into_iter()), Some(0.53));
        assert_eq!(unpaired_max_cost([three, one + one], all.into_iter()), None);
        assert_eq!(unpaired_max_cost([one, one], all.into_iter()), None);
        opposite.settlements.get_mut("4").unwrap().phase = Phase::Failed;
        let all = [&late, &opposite, &early, &mid];
        assert_eq!(
            unpaired_max_cost([three, U256::ZERO], all.into_iter()),
            Some(0.76)
        );
        let mut no = lot(No, 5, 25);
        no.settlements.get_mut("5").unwrap().net = one / U256::from(2);
        assert_eq!(
            unpaired_max_cost([U256::ZERO, one / U256::from(2)], [&no].into_iter()),
            Some(0.5)
        );
    }

    #[test]
    fn submitted_finalization_and_failure_are_idempotent_and_exact() {
        use super::super::settlement::{Event, Fact, Phase, Source, reduce};
        let original = record();
        let mut event = Event {
            source: Source::Stream,
            session: 1,
            timestamp_ns: Some(1),
            settlement_id: "sample".into(),
            order_id: "1".into(),
            order_hash: original.order_hash.clone().unwrap(),
            side: OrderSide::Buy,
            phase: Phase::Provisional,
            fact: Some(Fact {
                gross: integer("1300000000000000000").unwrap(),
                price: integer("962000000000000000").unwrap(),
                value: integer("1250600000000000000").unwrap(),
                is_maker: false,
            }),
            fee: None,
        };
        let (provisional, update) = reduce(&original, &event, 2).unwrap().unwrap();
        assert!(update.fill_correction.is_none());
        assert_eq!(
            provisional.details.as_ref().unwrap().net_filled_wei,
            "1298972972972972973"
        );
        assert!(reduce(&provisional, &event, 3).unwrap().is_none());
        let mut legacy = original.clone();
        legacy.details.as_mut().unwrap().fee_rate_bps = None;
        assert!(reduce(&legacy, &event, 3).is_err());
        let mut value = serde_json::to_value(&provisional).unwrap();
        value["details"]["settlements"]["sample"]
            .as_object_mut()
            .unwrap()
            .remove("evidence");
        let legacy: PredictRecoveryRecord = serde_json::from_value(value).unwrap();
        let legacy_entry = &legacy.details.as_ref().unwrap().settlements["sample"];
        assert_eq!(legacy_entry.evidence.source, Source::Legacy);
        assert_eq!(
            legacy_entry.net,
            provisional.details.as_ref().unwrap().settlements["sample"].net
        );
        assert!(legacy_entry.evidence.verified.is_none());
        let restarted: PredictRecoveryRecord =
            serde_json::from_slice(&serde_json::to_vec(&provisional).unwrap()).unwrap();
        assert_eq!(restarted, provisional);
        for difference in [0i64, 100, -100] {
            event.source = Source::Stream;
            event.phase = Phase::Confirmed;
            event.fee = Some(FillFee {
                amount: U256::from((1_027_027_027_027_027i64 + difference) as u64),
                asset: FeeAsset::Shares,
            });
            let (confirmed, correction) = reduce(&restarted, &event, 4).unwrap().unwrap();
            assert!(correction.fill_correction.is_some());
            let expected = integer("1298972972972972973").unwrap();
            let expected = if difference >= 0 {
                expected - U256::from(difference as u64)
            } else {
                expected + U256::from((-difference) as u64)
            };
            assert_eq!(
                net_filled(confirmed.details.as_ref().unwrap()).unwrap(),
                expected
            );
            assert!(reduce(&confirmed, &event, 5).unwrap().is_none());
            let (direct, _) = reduce(&original, &event, 4).unwrap().unwrap();
            assert_eq!(
                net_filled(direct.details.as_ref().unwrap()).unwrap(),
                expected
            );
            event.phase = Phase::Provisional;
            event.fee = None;
            assert!(reduce(&confirmed, &event, 6).unwrap().is_none());
            event.phase = Phase::Failed;
            let (quarantined, update) = reduce(&confirmed, &event, 7).unwrap().unwrap();
            assert_eq!(update.filled_quantity, units(expected).unwrap());
            assert!(update.fill_correction.is_none());
            assert_eq!(
                quarantined.details.as_ref().unwrap().settlements["sample"].phase,
                Phase::Confirmed
            );
            event.phase = Phase::Confirmed;
            event.fee = confirmed.details.as_ref().unwrap().settlements["sample"].actual_fee;
            assert!(reduce(&quarantined, &event, 8).unwrap().is_none());
            event.source = Source::Venue;
            let (verified, _) = reduce(&quarantined, &event, 9).unwrap().unwrap();
            assert!(
                verified.details.as_ref().unwrap().settlements["sample"]
                    .evidence
                    .quarantine
                    .is_none()
            );
            assert!(reduce(&verified, &event, 10).unwrap().is_none());
            event.phase = Phase::Failed;
            event.fact = None;
            event.fee = None;
            assert!(reduce(&verified, &event, 11).is_err());
            event.phase = Phase::Confirmed;
            event.fact = confirmed.details.as_ref().unwrap().settlements["sample"]
                .fact
                .clone();
        }
        event.source = Source::Stream;
        event.phase = Phase::Failed;
        event.fee = None;
        let (isolated, _) = reduce(&restarted, &event, 12).unwrap().unwrap();
        assert_eq!(
            isolated.details.as_ref().unwrap().net_filled_wei,
            restarted.details.as_ref().unwrap().net_filled_wei
        );
        assert!(reduce(&isolated, &event, 13).unwrap().is_none());
        event.source = Source::Venue;
        let (failed, correction) = reduce(&isolated, &event, 14).unwrap().unwrap();
        assert_eq!(correction.filled_quantity, 0.0);
        assert_eq!(failed.details.as_ref().unwrap().filled_wei, "0");
        assert!(reduce(&failed, &event, 15).unwrap().is_none());
    }

    #[test]
    fn rest_match_recovery_uses_order_party_fee_and_requires_complete_gross() {
        let hash = format!("0x{}", "ab".repeat(32));
        let row = json!({
            "transactionHash": format!("0x{}", "cd".repeat(32)),
            "settlementId": "settlement-1",
            "amountFilled": "1300000000000000000",
            "priceExecuted": "962000000000000000",
            "taker": {
                "hash": hash, "quoteType": "Bid",
                "amount": "1300000000000000000",
                "fee": {"amount": "1027027027027027", "type": "SHARES"}
            },
            "makers": [{
                "hash": format!("0x{}", "ef".repeat(32)), "quoteType": "Ask",
                "amount": "1300000000000000000",
                "fee": {"amount": "0", "type": "COLLATERAL"}
            }]
        });
        let fills = recover_match_fills(
            std::slice::from_ref(&row),
            &hash,
            OrderSide::Buy,
            Some(U256::from(1_300_000_000_000_000_000_u128)),
        )
        .unwrap()
        .unwrap();
        assert_eq!(fills.len(), 1);
        assert_eq!(
            recover_match_fills(&[row.clone(), row.clone()], &hash, OrderSide::Buy, None)
                .unwrap()
                .unwrap()
                .len(),
            1
        );
        let mut conflict = row.clone();
        conflict["priceExecuted"] = "961000000000000000".into();
        assert!(
            recover_match_fills(&[row.clone(), conflict], &hash, OrderSide::Buy, None)
                .unwrap()
                .is_none()
        );
        let mut incomplete = row.clone();
        incomplete["taker"]["fee"] = Value::Null;
        assert!(
            recover_match_fills(&[incomplete], &hash, OrderSide::Buy, None)
                .unwrap()
                .is_none()
        );
        assert_eq!(fills[0].fee.amount, U256::from(1_027_027_027_027_027_u128));
        assert_eq!(fills[0].fee.asset, FeeAsset::Shares);
        assert_eq!(
            normalize_fill(OrderSide::Buy, fills[0].gross_shares, fills[0].fee)
                .unwrap()
                .net_outcome_shares,
            U256::from(1_298_972_972_972_972_973_u128)
        );
        assert!(
            recover_match_fills(
                std::slice::from_ref(&row),
                &hash,
                OrderSide::Buy,
                Some(U256::from(1_400_000_000_000_000_000_u128)),
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn recovery_prices_each_maker_at_its_own_level() {
        let mut row = json!({
            "settlementId":"s1", "priceExecuted":"848037383177570093",
            "makers":[
                {"hash":"a","price":"820000000000000000"},
                {"hash":"b","price":"910000000000000000","quoteType":"Bid",
                 "amount":"5000000000000000000","fee":{"amount":"0","type":"SHARES"}}
            ]
        });
        let recover =
            |r: &Value| recover_match_fills(std::slice::from_ref(r), "b", OrderSide::Buy, None);
        let fills = recover(&row).unwrap().unwrap();
        let fact = fills[0].fact.as_ref().unwrap();
        assert!(fact.is_maker);
        assert_eq!(fact.price, U256::from(910_000_000_000_000_000u64));
        assert_eq!(fact.value, U256::from(4_550_000_000_000_000_000u64));
        row["makers"][1]["price"] = Value::Null;
        assert!(recover(&row).is_err());
    }

    #[test]
    fn position_dust_excludes_threshold() {
        assert!(within_position_dust(0.009999));
        assert!(!within_position_dust(0.01));
        assert!(!within_position_dust(0.010001));
    }

    #[test]
    fn rest_reconciliation_preserves_exact_fills_and_handles_index_lag() {
        let dir = tempfile::tempdir().unwrap();
        let identity = super::super::execution_state::PredictStateIdentity {
            schema_version: 2,
            wallet_mode: super::super::execution_config::PredictWalletMode::Eoa,
            chain_id: 97,
            wallet_address: Address::ZERO.to_string(),
            maker_address: Address::ZERO.to_string(),
            trader_id: "TEST-001".into(),
        };
        let state = PredictExecutionState::open(dir.path(), &identity).unwrap();
        let net = integer("1298972972972972973").unwrap();
        let mut account = Account::default();
        account.updated_at_ns = 1;
        account.positions.insert("123".into(), net);
        for remote in [U256::ZERO, net / U256::from(2), net] {
            account
                .reconcile_positions(HashMap::from([("123".into(), remote)]), &state, true, true)
                .unwrap();
            assert_eq!(account.positions["123"], net);
            assert_eq!(account.reconciliation_frozen, remote != net);
        }
        for dust in [
            9_000_000_000_000_000u64,
            9_999_999_999_999_999,
            10_000_000_000_000_000,
            10_000_000_000_000_001,
            11_000_000_000_000_000,
        ] {
            account
                .reconcile_positions(
                    HashMap::from([("123".into(), net - U256::from(dust))]),
                    &state,
                    false,
                    true,
                )
                .unwrap();
            assert_eq!(account.positions["123"], net);
            assert_eq!(
                account.reconciliation_frozen,
                dust >= 10_000_000_000_000_000
            );
        }
        account
            .reconcile_positions(HashMap::from([("123".into(), net)]), &state, false, true)
            .unwrap();
        assert!(!account.reconciliation_frozen);
    }

    #[tokio::test]
    async fn restart_reconciles_unknown_orders_and_rest_cancel_keeps_racing_fills() {
        use axum::{
            Json, Router,
            extract::State,
            routing::{get, post},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        for account_mode in [false, true] {
            let wallet = super::super::wallet::tests::wallet(account_mode).trading_account();
            let phase = Arc::new(AtomicUsize::new(0));
            let app = Router::new()
            .route("/v1/account", get(move || async move {Json(json!({"success":true,"data":{"address":wallet}}))}))
            .route("/v1/orders", get(move |State(p):State<Arc<AtomicUsize>>| async move {
                let n=p.load(Ordering::SeqCst);
                let mut rows=if n>=3 {vec![]} else {vec![remote_account("OPEN", if n==0 {"3000000000000000000"} else {"4000000000000000000"}, wallet)]};
                if n==4 {let mut external=remote_account("OPEN","0",wallet);external["order"]["hash"]=json!(format!("0x{}","cd".repeat(32)));rows.push(external);}
                Json(json!({"success":true,"data":rows}))
            }))
            .route("/v1/orders/{hash}", get(move |State(p):State<Arc<AtomicUsize>>| async move {
                let n=p.load(Ordering::SeqCst);
                Json(json!({"success":true,"data":remote_account(if n>=3 {"CANCELLED"} else {"OPEN"},if n==0 {"3000000000000000000"} else {"4000000000000000000"},wallet)}))
            }))
            .route("/v1/orders/remove", post(|State(p):State<Arc<AtomicUsize>>,Json(body):Json<Value>| async move {
                assert_eq!(body,json!({"data":{"ids":["1"]}}));
                if p.load(Ordering::SeqCst)==2 {Json(json!({"success":true,"removed":[],"noop":[],"rejected":["1"]}))}
                else {p.store(1,Ordering::SeqCst);Json(json!({"success":true,"removed":[],"noop":["1"],"rejected":[]}))}
            }))
            .route("/v1/positions",get(|State(p):State<Arc<AtomicUsize>>| async move {
                Json(json!({"success":true,"data":[{"id":"p-1","outcome":{"onChainId":"123"},"amount":if p.load(Ordering::SeqCst)==0 {"3000000000000000000"}else{"4000000000000000000"}},
                    {"id":"external-position","outcome":{"onChainId":"999"},"amount":"2000000000000000000"}]}))
            }))
            .route("/v1/orders/matches", get(||async {
                let row=json!({"transactionHash":format!("0x{}","ee".repeat(32)),"taker":{"hash":format!("0x{}","ab".repeat(32))},"makers":[]});
                Json(json!({"success":true,"data":[row.clone(),row]}))
            }))
            .route("/rpc",post(|Json(v):Json<Value>|async move {
                let result=match v["method"].as_str().unwrap() {
                    "eth_chainId"=>json!("0x61"), "eth_blockNumber"=>json!("0x11"),
                    "eth_call"=>json!(format!("0x{:064x}",U256::from(100)*U256::from(10).pow(U256::from(18)))),
                    "eth_getTransactionReceipt"=>json!({"transactionHash":v["params"][0],"status":"0x1","blockNumber":"0x10"}),
                    _=>panic!("account reconciliation must not broadcast a transaction"),
                };Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
            })).with_state(phase.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let rest = PredictRest::mock(base.clone());
            let rpc = PredictRpc::mock(format!("{base}/rpc"), 97);
            let identity = super::super::execution_state::PredictStateIdentity {
                schema_version: 2,
                wallet_mode: if account_mode {
                    super::super::execution_config::PredictWalletMode::PredictAccount
                } else {
                    super::super::execution_config::PredictWalletMode::Eoa
                },
                chain_id: 97,
                wallet_address: super::super::wallet::tests::wallet(account_mode)
                    .signing_wallet()
                    .to_string(),
                maker_address: format!("{wallet}"),
                trader_id: "TEST-001".into(),
            };
            let dir = tempfile::tempdir().unwrap();
            let mut state = PredictExecutionState::open(dir.path(), &identity).unwrap();
            let mut unknown = record();
            unknown.details.as_mut().unwrap().fee_rate_bps = None;
            unknown.status = RecoveryStatus::Unknown;
            unknown.details.as_mut().unwrap().order_id = None;
            unknown.details.as_mut().unwrap().pending_cancel = false;
            state.reserve(&unknown).unwrap();
            drop(state);
            let mut state = PredictExecutionState::open(dir.path(), &identity).unwrap();
            assert!(state.reserve(&unknown).is_err());
            let mut account = Account::default();
            let updates = account
                .refresh(&rest, &rpc, wallet, &mut state, 2)
                .await
                .unwrap();
            assert_eq!(updates.len(), 1);
            assert_eq!(updates[0].filled_quantity, 0.);
            assert!(!account.ready);
            assert_eq!(account.settlement_count, 1);
            assert!((account.free_collateral - 97.2).abs() < 1e-8);
            assert_eq!(units(account.positions["999"]).unwrap(), 2.);
            assert!(
                account
                    .refresh(&rest, &rpc, wallet, &mut state, 3)
                    .await
                    .unwrap()
                    .is_empty()
            );
            let update = account
                .cancel(&rest, &mut state, "c-1", wallet, 4)
                .await
                .unwrap();
            assert!(update.is_none());
            assert!(
                state.records()["c-1"]
                    .details
                    .as_ref()
                    .unwrap()
                    .pending_cancel
            );
            assert!(!account.ready);
            phase.store(2, Ordering::SeqCst);
            assert!(
                account
                    .cancel(&rest, &mut state, "c-1", wallet, 5)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(!account.ready);
            phase.store(3, Ordering::SeqCst);
            let updates = account
                .refresh(&rest, &rpc, wallet, &mut state, 6)
                .await
                .unwrap();
            assert_eq!(updates[0].status, OrderEventStatus::Canceled);
            assert_eq!(updates[0].filled_quantity, 0.);
            assert!(!account.ready);
            assert_eq!(account.free_collateral, 100.);
            // 缺少链上余额取证时，旧累计记录也不能直接用 REST 修平库存。
            assert_eq!(units(account.positions["123"]).unwrap(), 3.);
            assert!(account.reconciliation_frozen);
            phase.store(4, Ordering::SeqCst);
            account
                .refresh(&rest, &rpc, wallet, &mut state, 7)
                .await
                .unwrap();
            assert_eq!(account.external_orders, 1);
            assert!(!account.ready);
            server.abort();
        }
    }
    fn confirm_maker_fills(
        mut order: PredictRecoveryRecord,
        parts: &[&str],
    ) -> PredictRecoveryRecord {
        use super::super::settlement::{Event, Fact, Phase, Source, reduce};
        for (index, gross) in parts.iter().enumerate() {
            let event = Event {
                source: Source::Wallet,
                session: 1,
                timestamp_ns: Some(1),
                settlement_id: index.to_string(),
                order_id: "1".into(),
                order_hash: order.order_hash.clone().unwrap(),
                side: OrderSide::Buy,
                phase: Phase::Confirmed,
                fact: Some(Fact {
                    gross: integer(gross).unwrap(),
                    price: integer("400000000000000000").unwrap(),
                    value: integer(gross).unwrap() * U256::from(2) / U256::from(5),
                    is_maker: true,
                }),
                fee: Some(FillFee {
                    asset: FeeAsset::Collateral,
                    amount: U256::ZERO,
                }),
            };
            order = reduce(&order, &event, 3).unwrap().unwrap().0;
        }
        order
    }

    #[test]
    fn post_only_filled_one_wei_short_requires_exact_confirmed_fills() {
        let wallet = "0x0000000000000000000000000000000000000001"
            .parse()
            .unwrap();
        let mut order = record();
        order.details.as_mut().unwrap().intent.post_only = true;
        let filled = "9999999999999999999";
        let venue = remote("FILLED", filled);
        assert!(apply_remote(&order, &venue, wallet, 2).unwrap().is_none());
        let mut order = confirm_maker_fills(order, &["3030303030303030302", "6969696969696969697"]);
        let done = apply_remote(&order, &venue, wallet, 4).unwrap().unwrap().0;
        assert_eq!(done.status, RecoveryStatus::Filled);
        assert_eq!(done.details.as_ref().unwrap().filled_wei, filled);
        assert!(!done.details.as_ref().unwrap().pending_cancel);
        assert!(apply_remote(&done, &venue, wallet, 5).unwrap().is_none());
        assert!(apply_remote(&order, &remote("FILLED", "9999999999999999998"), wallet, 4).is_err());
        order
            .details
            .as_mut()
            .unwrap()
            .settlements
            .get_mut("1")
            .unwrap()
            .evidence
            .verified = None;
        assert!(apply_remote(&order, &venue, wallet, 5).unwrap().is_none());
    }

    #[test]
    fn post_only_filled_four_parts_two_wei_short_preserves_actual_quantity() {
        let wallet = "0x0000000000000000000000000000000000000001"
            .parse()
            .unwrap();
        let mut order = record();
        let d = order.details.as_mut().unwrap();
        d.intent.post_only = true;
        d.intent.quantity = 5.;
        d.taker_amount = "5000000000000000000".into();
        d.maker_amount = "2000000000000000000".into();
        let filled = "4999999999999999998";
        let mut value = remote_value("FILLED", filled);
        value["amount"] = json!(d.taker_amount);
        value["order"]["takerAmount"] = json!(d.taker_amount);
        value["order"]["makerAmount"] = json!(d.maker_amount);
        let venue = RemoteOrder::parse(value).unwrap();
        // 208721 的四笔实际成交数量。
        let mut order = confirm_maker_fills(
            order,
            &[
                "1369863013698630133",
                "2054794520547945203",
                "1369863013698630133",
                "205479452054794529",
            ],
        );
        let done = apply_remote(&order, &venue, wallet, 4).unwrap().unwrap().0;
        assert_eq!(done.status, RecoveryStatus::Filled);
        let d = done.details.as_ref().unwrap();
        assert_eq!(d.filled_wei, filled);
        assert_eq!(d.net_filled_wei, filled);
        assert!(apply_remote(&done, &venue, wallet, 5).unwrap().is_none());
        order
            .details
            .as_mut()
            .unwrap()
            .settlements
            .get_mut("3")
            .unwrap()
            .evidence
            .verified = None;
        assert!(apply_remote(&order, &venue, wallet, 5).unwrap().is_none());
    }

    #[test]
    fn market_filled_keeps_partial_ioc_and_pending_settlement_facts_separate() {
        let wallet = "0x0000000000000000000000000000000000000001"
            .parse()
            .unwrap();
        let partial = remote("FILLED", "3000000000000000000");
        let empty = remote("FILLED", "0");
        let full = remote("FILLED", "10000000000000000000");
        let mut order = record();
        assert!(apply_remote(&order, &partial, wallet, 2).is_err());
        let d = order.details.as_mut().unwrap();
        d.intent.order_kind = pm_contracts::OrderKind::Market;
        d.intent.limit_price = None;
        d.intent.time_in_force = pm_contracts::TimeInForce::Ioc;
        assert!(apply_remote(&order, &empty, wallet, 2).unwrap().is_none());
        let (done, update) = apply_remote(&order, &partial, wallet, 2).unwrap().unwrap();
        assert_eq!(done.status, RecoveryStatus::Canceled);
        assert_eq!(update.status, OrderEventStatus::Canceled);
        assert_eq!(
            update.filled_quantity, 0.,
            "REST cumulative volume is not an execution fact"
        );
        let d = order.details.as_mut().unwrap();
        d.intent.time_in_force = pm_contracts::TimeInForce::Fok;
        assert!(apply_remote(&order, &partial, wallet, 2).unwrap().is_none());
        assert_eq!(
            apply_remote(&order, &full, wallet, 2)
                .unwrap()
                .unwrap()
                .1
                .status,
            OrderEventStatus::Filled
        );
    }

    #[test]
    fn pending_cancel_keeps_cumulative_fills_duplicate_and_old_status_are_ignored() {
        let wallet = "0x0000000000000000000000000000000000000001"
            .parse()
            .unwrap();
        let mut legacy = record();
        legacy.details.as_mut().unwrap().fee_rate_bps = None;
        let (next, event) =
            apply_remote(&legacy, &remote("OPEN", "3000000000000000000"), wallet, 2)
                .unwrap()
                .unwrap();
        assert_eq!(event.filled_quantity, 0.);
        assert_eq!(
            next.details.as_ref().unwrap().filled_wei,
            "3000000000000000000"
        );
        assert_eq!(event.status, OrderEventStatus::PartiallyFilled);
        assert!(next.details.as_ref().unwrap().pending_cancel);
        assert!(
            apply_remote(&next, &remote("OPEN", "3000000000000000000"), wallet, 3)
                .unwrap()
                .is_none()
        );
        assert!(
            apply_remote(&next, &remote("OPEN", "0"), wallet, 3)
                .unwrap()
                .is_none()
        );
        let (done, event) =
            apply_remote(&next, &remote("FILLED", "10000000000000000000"), wallet, 4)
                .unwrap()
                .unwrap();
        assert_eq!(event.status, OrderEventStatus::Filled);
        assert_eq!(event.filled_quantity, 0.);
        assert_eq!(
            done.details.as_ref().unwrap().filled_wei,
            "10000000000000000000"
        );
        assert!(!done.details.as_ref().unwrap().pending_cancel);
        assert!(
            apply_remote(&done, &remote("OPEN", "10000000000000000000"), wallet, 5)
                .unwrap()
                .is_none()
        );
        assert!(apply_remote(&done, &remote("OPEN", "0"), Address::ZERO, 5).is_err());
    }
    #[test]
    fn positions_never_double_count_and_settlement_transactions_are_deduplicated() {
        let position =
            json!({"id":"p1","outcome":{"onChainId":"123"},"amount":"5000000000000000000"});
        assert_eq!(
            parse_positions(&[position.clone()]).unwrap()["123"],
            integer("5000000000000000000").unwrap()
        );
        assert!(parse_positions(&[position.clone(), position]).is_err());
        let settlement = json!({"transactionHash":format!("0x{}","ab".repeat(32))});
        assert_eq!(
            parse_settlements(&[settlement.clone(), settlement])
                .unwrap()
                .len(),
            1
        );
    }
}
