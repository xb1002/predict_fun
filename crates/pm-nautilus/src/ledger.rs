use anyhow::{Result, ensure};
use pm_contracts::{
    ExecutionSnapshot, OrderEventStatus, OrderSide, OrderUpdate, Outcome, TimeInForce, TradeIntent,
    Validate,
};
use serde::{Deserialize, Serialize};
use std::{cell::Cell, collections::BTreeMap};

pub fn terminal(status: OrderEventStatus) -> bool {
    matches!(
        status,
        OrderEventStatus::Filled
            | OrderEventStatus::Canceled
            | OrderEventStatus::Rejected
            | OrderEventStatus::Denied
            | OrderEventStatus::Expired
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submitted_cache_tracks_register_ack_terminal_late_fill_and_recovery() {
        let intent = TradeIntent {
            market_id: "m".into(),
            instrument_id: "yes".into(),
            outcome: Outcome::Yes,
            side: OrderSide::Buy,
            order_kind: pm_contracts::OrderKind::Limit,
            time_in_force: TimeInForce::Gtc,
            quantity: 10.0,
            quantity_unit: pm_contracts::QuantityUnit::Base,
            limit_price: Some(0.5),
            post_only: false,
            position_effect: pm_contracts::PositionEffect::OpenOrIncrease,
            valid_until_ns: None,
            reason: "test".into(),
            fair: None,
            raw_fair: None,
            bid: None,
            ask: None,
            edge: None,
            raw_edge: None,
            threshold: None,
        };
        let mut ledger = ExecutionLedger::new("m".into());
        assert!(!ledger.has_submitted());
        let mut update = ledger.register("one".into(), intent.clone(), 1).unwrap();
        assert!(ledger.has_submitted());
        update.status = OrderEventStatus::Accepted;
        update.ts_init_ns = 2;
        assert!(ledger.apply(&update).unwrap());
        assert!(!ledger.has_submitted());
        ledger.register("two".into(), intent.clone(), 3).unwrap();
        assert!(ledger.has_submitted());
        let wire = serde_json::to_value(&ledger).unwrap();
        assert!(wire.get("submitted_cache").is_none());
        let mut restored: ExecutionLedger = serde_json::from_value(wire).unwrap();
        assert!(restored.has_submitted());
        update.client_order_id = "two".into();
        update.status = OrderEventStatus::Canceled;
        update.ts_init_ns = 4;
        restored.apply(&update).unwrap();
        assert!(!restored.has_submitted());
        update.status = OrderEventStatus::PartiallyFilled;
        update.filled_quantity = 3.0;
        update.average_fill_price = Some(0.5);
        update.ts_init_ns = 5;
        restored.apply(&update).unwrap();
        assert!(!restored.has_submitted());
        assert_eq!(restored.orders()["two"].status, OrderEventStatus::Canceled);
        assert_eq!(restored.snapshot(5).yes_position_qty, 3.0);
        // 增量恢复覆盖已有缓存，随后登记新订单也不能复用旧的false。
        ledger
            .merge_checkpoint(restored.checkpoint_order("two").unwrap())
            .unwrap();
        assert!(!ledger.has_submitted());
        ledger.register("three".into(), intent, 6).unwrap();
        assert!(ledger.has_submitted());
        update.filled_quantity = 2.9;
        assert!(!ledger.apply(&update).unwrap());
        update.fill_correction = Some(pm_contracts::FillCorrection {
            correction_id: "settlement:confirmed".into(),
            expected_filled_quantity: 3.0,
            reason: pm_contracts::FillCorrectionReason::FeeFinalized,
        });
        ledger.opening_allowed = true;
        assert!(ledger.apply(&update).unwrap());
        assert_eq!(ledger.orders()["two"].status, OrderEventStatus::Canceled);
        assert_eq!(ledger.snapshot(7).yes_position_qty, 2.9);
        assert!(ledger.opening_allowed);
        let mut ledger: ExecutionLedger =
            serde_json::from_value(serde_json::to_value(ledger).unwrap()).unwrap();
        assert!(!ledger.apply(&update).unwrap());
        update.fill_correction.as_mut().unwrap().correction_id = "bad-baseline".into();
        assert!(ledger.apply(&update).is_err());
        assert_eq!(ledger.orders()["two"].filled, 2.9);
        update.filled_quantity = 3.0;
        update.fill_correction = Some(pm_contracts::FillCorrection {
            correction_id: "upward".into(),
            expected_filled_quantity: 2.9,
            reason: pm_contracts::FillCorrectionReason::FeeFinalized,
        });
        assert!(ledger.apply(&update).unwrap());
        assert_eq!(ledger.snapshot(8).yes_position_qty, 3.0);
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkingOrder {
    pub intent: TradeIntent,
    pub submitted_ns: i64,
    pub filled: f64,
    #[serde(default)]
    pub applied_corrections: std::collections::BTreeSet<String>,
    pub status: OrderEventStatus,
    pub cancel_at: Option<i64>,
    pub cancel_requested: bool,
    pub last_received_ns: i64,
    #[serde(default)]
    pub cancel_mode: pm_contracts::GtcCancelMode,
    #[serde(default)]
    pub ack_cancel_armed: bool,
    #[serde(default)]
    pub acknowledged_ns: Option<i64>,
    #[serde(default)]
    pub first_cancel_requested_ns: Option<i64>,
    #[serde(default)]
    pub last_cancel_requested_ns: Option<i64>,
    #[serde(default)]
    pub cancel_attempts: u64,
    #[serde(default)]
    pub cancel_not_before_ns: Option<i64>,
    #[serde(default)]
    pub last_command: Option<pm_contracts::ExecutionCommandUpdate>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionLedger {
    market_id: String,
    orders: BTreeMap<String, WorkingOrder>,
    // 派生只读缓存，不写入检查点；订单状态变化后立即失效。
    #[serde(skip)]
    submitted_cache: Cell<Option<bool>>,
    #[serde(skip)]
    active_orders: std::cell::RefCell<Option<std::collections::BTreeSet<String>>>,
    yes: f64,
    no: f64,
    pub free_collateral: f64,
    pub opening_allowed: bool,
    pub gtc_cancel_after_ns: i64,
    #[serde(default)]
    pub gtc_cancel_mode: pm_contracts::GtcCancelMode,
    pub cancel_retry_ns: i64,
}
impl ExecutionLedger {
    pub fn new(market_id: String) -> Self {
        Self {
            market_id,
            orders: BTreeMap::new(),
            submitted_cache: Cell::new(Some(false)),
            active_orders: Default::default(),
            yes: 0.0,
            no: 0.0,
            free_collateral: 0.0,
            opening_allowed: false,
            gtc_cancel_after_ns: 300_000_000,
            gtc_cancel_mode: Default::default(),
            cancel_retry_ns: 200_000_000,
        }
    }
    pub fn orders(&self) -> &BTreeMap<String, WorkingOrder> {
        &self.orders
    }
    #[cfg(test)]
    pub(crate) fn has_submitted(&self) -> bool {
        if let Some(value) = self.submitted_cache.get() {
            return value;
        }
        let value = self
            .orders
            .values()
            .any(|o| o.status == OrderEventStatus::Submitted);
        self.submitted_cache.set(Some(value));
        value
    }
    /// 增量恢复只复制本次订单；不扫描或复制已结束的历史订单。
    pub fn checkpoint_order(&self, id: &str) -> Result<Self> {
        let order = self
            .orders
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("unknown checkpoint order: {id}"))?;
        Ok(Self {
            market_id: self.market_id.clone(),
            orders: BTreeMap::from([(id.to_owned(), order.clone())]),
            submitted_cache: Cell::new(None),
            active_orders: Default::default(),
            yes: self.yes,
            no: self.no,
            free_collateral: self.free_collateral,
            opening_allowed: self.opening_allowed,
            gtc_cancel_after_ns: self.gtc_cancel_after_ns,
            gtc_cancel_mode: self.gtc_cancel_mode,
            cancel_retry_ns: self.cancel_retry_ns,
        })
    }
    /// 恢复日志按原顺序覆盖订单和账户标量，同时保留未变化的历史订单。
    pub fn merge_checkpoint(&mut self, mut delta: Self) -> Result<()> {
        delta.validate(&self.market_id)?;
        for (id, order) in std::mem::take(&mut delta.orders) {
            self.orders.insert(id, order);
        }
        delta.orders = std::mem::take(&mut self.orders);
        delta.submitted_cache.set(None);
        *delta.active_orders.get_mut() = None;
        *self = delta;
        Ok(())
    }
    /// 仅在上游完成 venue 对账后，采用 Nautilus cache 的持仓与余额。
    pub fn reconcile_balances(&mut self, yes: f64, no: f64, collateral: f64) -> Result<()> {
        ensure!(
            yes.is_finite()
                && no.is_finite()
                && collateral.is_finite()
                && yes >= 0.0
                && no >= 0.0
                && collateral >= 0.0,
            "invalid reconciled balances"
        );
        self.yes = yes;
        self.no = no;
        self.free_collateral = collateral;
        Ok(())
    }
    pub fn validate(&self, market_id: &str) -> Result<()> {
        ensure!(
            self.market_id == market_id,
            "restored ledger market mismatch"
        );
        ensure!(
            self.yes.is_finite()
                && self.no.is_finite()
                && self.free_collateral.is_finite()
                && self.yes >= 0.0
                && self.no >= 0.0
                && self.free_collateral >= 0.0,
            "invalid restored balances"
        );
        ensure!(
            self.gtc_cancel_after_ns > 0 && self.cancel_retry_ns > 0,
            "invalid restored cancel timing"
        );
        for (id, order) in &self.orders {
            order.intent.validate()?;
            ensure!(
                !id.is_empty()
                    && order.intent.market_id == market_id
                    && order.filled.is_finite()
                    && order.filled >= 0.0
                    && order.submitted_ns >= 0
                    && order.last_received_ns >= 0,
                "invalid restored order"
            );
        }
        Ok(())
    }
    /// 官方签名金额量化可能调整 base quantity，pending 必须使用最终 cache 数量。
    pub fn update_quantity(&mut self, id: &str, quantity: f64) -> Result<()> {
        let order = self
            .orders
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown quantity update"))?;
        ensure!(
            quantity.is_finite() && quantity > 0.0,
            "invalid normalized quantity"
        );
        order.intent.quantity = quantity;
        Ok(())
    }
    pub fn register(&mut self, id: String, intent: TradeIntent, now: i64) -> Result<OrderUpdate> {
        intent.validate()?;
        ensure!(
            intent.market_id == self.market_id && !self.orders.contains_key(&id),
            "duplicate or mismatched order"
        );
        ensure!(
            self.gtc_cancel_after_ns > 0 && self.cancel_retry_ns > 0,
            "invalid cancel timing"
        );
        let cancel_at = if intent.time_in_force == TimeInForce::Gtc
            && self.gtc_cancel_mode != pm_contracts::GtcCancelMode::OnAckOnly
        {
            Some(
                now.checked_add(self.gtc_cancel_after_ns)
                    .ok_or_else(|| anyhow::anyhow!("cancel timestamp overflow"))?,
            )
        } else {
            None
        };
        let update = OrderUpdate {
            market_id: self.market_id.clone(),
            instrument_id: intent.instrument_id.clone(),
            client_order_id: id.clone(),
            status: OrderEventStatus::Submitted,
            ts_event_ns: now,
            ts_init_ns: now,
            filled_quantity: 0.0,
            fill_correction: None,
            average_fill_price: None,
            reason: "local submission".into(),
        };
        self.submitted_cache.set(Some(true));
        self.orders.insert(
            id.clone(),
            WorkingOrder {
                intent,
                submitted_ns: now,
                filled: 0.0,
                applied_corrections: Default::default(),
                status: OrderEventStatus::Submitted,
                cancel_at,
                cancel_requested: false,
                last_received_ns: now,
                cancel_mode: self.gtc_cancel_mode,
                ack_cancel_armed: false,
                acknowledged_ns: None,
                first_cancel_requested_ns: None,
                last_cancel_requested_ns: None,
                cancel_attempts: 0,
                cancel_not_before_ns: None,
                last_command: None,
            },
        );
        self.refresh_active_order(&id);
        Ok(update)
    }
    /// Maker 报价由策略撤换，不使用 taker 的提交超时或 ACK 即撤。
    pub fn hold_quote(&mut self, id: &str) {
        let order = self.orders.get_mut(id).expect("刚登记的报价订单");
        order.cancel_at = None;
        order.cancel_mode = pm_contracts::GtcCancelMode::AfterSubmit;
    }

    pub fn apply(&mut self, update: &OrderUpdate) -> Result<bool> {
        self.apply_observed(update, true)
    }

    /// 恢复缺少来源的旧订单时保留经济量，但不得补造业务 ACK。
    pub fn apply_observed(
        &mut self,
        update: &OrderUpdate,
        accepted_evidence: bool,
    ) -> Result<bool> {
        update.validate()?;
        let order = self
            .orders
            .get_mut(&update.client_order_id)
            .ok_or_else(|| anyhow::anyhow!("unmapped order update: {}", update.client_order_id))?;
        ensure!(
            update.market_id == self.market_id
                && update.instrument_id == order.intent.instrument_id,
            "update identity mismatch"
        );
        // ACK 可晚于成交；旧累计量或旧非终态不能回退已知状态。
        if let Some(correction) = &update.fill_correction {
            if order
                .applied_corrections
                .contains(&correction.correction_id)
            {
                return Ok(false);
            }
            ensure!(
                (order.filled - correction.expected_filled_quantity).abs() <= 1e-10,
                "fill correction baseline mismatch"
            );
            ensure!(
                update.filled_quantity <= order.intent.quantity + 1e-10,
                "corrected fill exceeds order"
            );
            let delta = update.filled_quantity - order.filled;
            let signed = if order.intent.side == OrderSide::Buy {
                delta
            } else {
                -delta
            };
            match order.intent.outcome {
                Outcome::Yes => self.yes += signed,
                Outcome::No => self.no += signed,
            }
            order.filled = update.filled_quantity;
            order
                .applied_corrections
                .insert(correction.correction_id.clone());
            order.last_received_ns = order.last_received_ns.max(update.ts_init_ns);
            if correction.reason == pm_contracts::FillCorrectionReason::SettlementFailed
                && order.status == OrderEventStatus::Filled
                && (!terminal(update.status) || update.status == OrderEventStatus::Canceled)
            {
                order.status = update.status;
                order.ack_cancel_armed = false;
            }
            self.refresh_active_order(&update.client_order_id);
            self.submitted_cache.set(None);
            return Ok(true);
        }
        if update.filled_quantity < order.filled - 1e-10 {
            return Ok(false);
        }
        if order.status == OrderEventStatus::Filled
            && update.status != OrderEventStatus::Filled
            && update.filled_quantity <= order.filled
        {
            return Ok(false);
        }
        if terminal(order.status)
            && !terminal(update.status)
            && update.filled_quantity <= order.filled
        {
            return Ok(false);
        }
        let delta = update.filled_quantity - order.filled;
        // 官方对账可能用更早的cache事件时间封装终态；确认终态不应被旧ACK时间挡住。
        if delta <= 1e-10
            && (update.status == order.status
                || (update.ts_init_ns < order.last_received_ns && !terminal(update.status)))
        {
            return Ok(false);
        }
        let signed = if order.intent.side == OrderSide::Buy {
            delta
        } else {
            -delta
        };
        match order.intent.outcome {
            Outcome::Yes => self.yes += signed,
            Outcome::No => self.no += signed,
        }
        order.filled = update.filled_quantity;
        if !terminal(order.status) || terminal(update.status) {
            order.status = update.status;
        }
        order.last_received_ns = order.last_received_ns.max(update.ts_init_ns);
        if accepted_evidence
            && matches!(
                update.status,
                OrderEventStatus::Accepted
                    | OrderEventStatus::PartiallyFilled
                    | OrderEventStatus::Filled
            )
        {
            // 首次确认或新增成交允许再次立即撤单；重复回报在上面已被过滤。
            if order.acknowledged_ns.is_none() || delta > 1e-10 {
                order.ack_cancel_armed = false;
            }
            order.acknowledged_ns.get_or_insert(update.ts_init_ns);
        }
        if terminal(update.status) {
            order.cancel_at = None;
            order.cancel_requested = false;
        }
        self.submitted_cache.set(None);
        self.refresh_active_order(&update.client_order_id);
        Ok(true)
    }
    /// 新回执立即撤单并替换旧计划，提交期限兜底不妨碍迟到 ACK 再次触发。
    pub fn arm_ack_cancel(&mut self, id: &str, now: i64) -> Result<bool> {
        let order = self
            .orders
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown cancel order"))?;
        if order.intent.time_in_force != TimeInForce::Gtc
            || !order.cancel_mode.cancels_on_ack()
            || terminal(order.status)
            || order.acknowledged_ns.is_none()
            || order.ack_cancel_armed
            || order.filled >= order.intent.quantity - 1e-10
        {
            return Ok(false);
        }
        order.ack_cancel_armed = true;
        order.cancel_at = Some(now);
        Ok(true)
    }
    pub fn due_cancels(&self, now: i64) -> Vec<String> {
        self.active_order_ids()
            .iter()
            .filter(|id| self.cancel_due(id, now))
            .cloned()
            .collect()
    }

    pub fn cancel_due(&self, id: &str, now: i64) -> bool {
        self.orders.get(id).is_some_and(|order| {
            !terminal(order.status)
                && order.cancel_at.is_some_and(|at| at <= now)
                && order.cancel_not_before_ns.is_none_or(|at| at <= now)
        })
    }
    fn active_order_ids(&self) -> std::cell::Ref<'_, std::collections::BTreeSet<String>> {
        let mut active = self.active_orders.borrow_mut();
        // 索引不落盘；恢复后只重建一次，后续回报按订单维护。
        active.get_or_insert_with(|| {
            self.orders
                .iter()
                .filter(|(_, order)| !terminal(order.status))
                .map(|(id, _)| id.clone())
                .collect()
        });
        drop(active);
        std::cell::Ref::map(self.active_orders.borrow(), |active| {
            active.as_ref().unwrap()
        })
    }

    fn refresh_active_order(&mut self, id: &str) {
        if let Some(active) = self.active_orders.get_mut() {
            if terminal(self.orders[id].status) {
                active.remove(id);
            } else {
                active.insert(id.to_owned());
            }
        }
    }

    pub fn correct_fill(&mut self, id: &str, filled: f64) -> Result<()> {
        let o = self
            .orders
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown correction order"))?;
        ensure!(
            filled.is_finite() && filled >= 0.0 && filled <= o.filled,
            "invalid cumulative void"
        );
        let delta = filled - o.filled;
        let signed = if o.intent.side == OrderSide::Buy {
            delta
        } else {
            -delta
        };
        match o.intent.outcome {
            Outcome::Yes => self.yes += signed,
            Outcome::No => self.no += signed,
        }
        o.filled = filled;
        self.opening_allowed = false;
        Ok(())
    }
    /// 恢复实际发送记录，不凭恢复动作补造历史尝试。
    pub fn restore_cancel_dispatch(
        &mut self,
        id: &str,
        attempts: u64,
        dispatched: i64,
    ) -> Result<()> {
        let o = self
            .orders
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown cancel order"))?;
        if terminal(o.status) || attempts <= o.cancel_attempts {
            return Ok(());
        }
        o.cancel_attempts = attempts;
        if attempts == 1 {
            o.first_cancel_requested_ns.get_or_insert(dispatched);
        }
        o.last_cancel_requested_ns = Some(dispatched);
        o.cancel_requested = true;
        o.cancel_at = Some(
            dispatched
                .checked_add(self.cancel_retry_ns)
                .ok_or_else(|| anyhow::anyhow!("cancel retry overflow"))?,
        );
        Ok(())
    }

    pub fn constrain_cancel(&mut self, id: &str, not_before: i64) -> Result<()> {
        let o = self
            .orders
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown cancel order"))?;
        o.cancel_not_before_ns = Some(
            o.cancel_not_before_ns
                .map_or(not_before, |old| old.max(not_before)),
        );
        Ok(())
    }

    pub fn plan_cancel(&mut self, id: &str, now: i64) -> Result<()> {
        let o = self
            .orders
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown cancel order"))?;
        if !terminal(o.status) {
            if o.cancel_attempts == 0 {
                o.cancel_at = Some(o.cancel_at.map_or(now, |at| at.min(now)));
            } else {
                o.cancel_at.get_or_insert(now);
            }
        }
        Ok(())
    }

    pub fn defer_cancel(&mut self, id: &str, now: i64) -> Result<()> {
        let order = self
            .orders
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown cancel order"))?;
        if !terminal(order.status) && order.cancel_at.is_some_and(|at| at <= now) {
            order.cancel_at = Some(
                now.checked_add(self.cancel_retry_ns)
                    .ok_or_else(|| anyhow::anyhow!("cancel retry overflow"))?,
            );
        }
        Ok(())
    }

    pub fn cancel_sent(&mut self, id: &str, now: i64) -> Result<()> {
        let order = self
            .orders
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown cancel order"))?;
        order.cancel_requested = true;
        order.first_cancel_requested_ns.get_or_insert(now);
        order.last_cancel_requested_ns = Some(now);
        order.cancel_attempts = order
            .cancel_attempts
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("cancel attempt overflow"))?;
        order.cancel_at = Some(
            now.checked_add(self.cancel_retry_ns)
                .ok_or_else(|| anyhow::anyhow!("cancel retry overflow"))?,
        );
        Ok(())
    }
    pub fn apply_command(&mut self, update: &pm_contracts::ExecutionCommandUpdate) -> Result<bool> {
        use pm_contracts::ExecutionCommandResult;
        update.validate()?;
        let order = self
            .orders
            .get(&update.client_order_id)
            .ok_or_else(|| anyhow::anyhow!("unknown command order"))?;
        ensure!(
            update.market_id == self.market_id
                && update.instrument_id == order.intent.instrument_id,
            "command identity mismatch"
        );
        if order.last_command.as_ref() == Some(update) {
            return Ok(false);
        }
        if terminal(order.status) {
            return Ok(false);
        }
        if let Some(attempt) = update.attempt {
            if attempt < order.cancel_attempts
                || (update.result == ExecutionCommandResult::Requested
                    && attempt == order.cancel_attempts)
                || (order.last_command.as_ref().is_some_and(|old| {
                    old.attempt == Some(attempt) && old.result != ExecutionCommandResult::Requested
                }))
            {
                return Ok(false);
            }
            ensure!(attempt <= order.cancel_attempts + 1, "command attempt gap");
        }
        if update.attempt.is_none()
            && order
                .last_cancel_requested_ns
                .is_some_and(|at| update.ts_init_ns < at)
        {
            return Ok(false);
        }
        match update.result {
            ExecutionCommandResult::Requested => {
                self.cancel_sent(&update.client_order_id, update.ts_init_ns)?;
            }
            ExecutionCommandResult::Rejected => {
                self.cancel_rejected(&update.client_order_id, update.ts_init_ns)?;
            }
            ExecutionCommandResult::Succeeded | ExecutionCommandResult::OutcomeUnknown => {}
        }
        let order = self
            .orders
            .get_mut(&update.client_order_id)
            .expect("validated order");
        if let Some(at) = update.not_before_ns {
            order.cancel_not_before_ns =
                Some(order.cancel_not_before_ns.map_or(at, |old| old.max(at)));
        }
        order.last_command = Some(update.clone());
        Ok(true)
    }
    pub fn cancel_rejected(&mut self, id: &str, now: i64) -> Result<()> {
        let o = self
            .orders
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown cancel order"))?;
        if !terminal(o.status) {
            o.cancel_requested = false;
            // 严格回执模式的拒绝回报不能凭空启动首次撤单。
            if o.cancel_mode == pm_contracts::GtcCancelMode::OnAckOnly
                && o.acknowledged_ns.is_none()
            {
                return Ok(());
            }
            // 旧请求的迟到拒绝不能推迟新回执已刷新的定时器。
            if o.cancel_at.is_none() {
                o.cancel_at = Some(
                    now.checked_add(self.cancel_retry_ns)
                        .ok_or_else(|| anyhow::anyhow!("cancel retry overflow"))?,
                );
            }
        }
        Ok(())
    }
    pub fn snapshot(&self, now: i64) -> ExecutionSnapshot {
        let mut s = ExecutionSnapshot {
            timestamp_ns: now,
            market_id: self.market_id.clone(),
            yes_position_qty: self.yes,
            no_position_qty: self.no,
            unpaired_max_cost: None,
            pending_yes_qty: 0.0,
            pending_no_qty: 0.0,
            rollback_yes_qty: 0.0,
            rollback_no_qty: 0.0,
            free_collateral: self.free_collateral,
            opening_allowed: self.opening_allowed,
            pending_close: false,
            pending_reduce_yes_qty: 0.0,
            pending_reduce_no_qty: 0.0,
        };
        for id in self.active_order_ids().iter() {
            let o = &self.orders[id];
            let remaining = (o.intent.quantity - o.filled).max(0.0);
            match (o.intent.outcome, o.intent.side) {
                (Outcome::Yes, OrderSide::Buy) => s.pending_yes_qty += remaining,
                (Outcome::No, OrderSide::Buy) => s.pending_no_qty += remaining,
                (Outcome::Yes, OrderSide::Sell) => s.pending_reduce_yes_qty += remaining,
                (Outcome::No, OrderSide::Sell) => s.pending_reduce_no_qty += remaining,
            }
        }
        s.pending_close = s.pending_reduce_yes_qty > 0.0 || s.pending_reduce_no_qty > 0.0;
        s
    }
}
