//! 对称单档买入：不设独立平仓单；改善报价时允许旧、新单短暂共存。
use std::collections::BTreeMap;

use pm_contracts::{
    DecisionContext, ExecutionSnapshot, ManagedStrategy, OrderUpdate, Outcome, Strategy,
    TradeIntent, Validate,
};
use serde::{Deserialize, Serialize};

pub use crate::maker::MakerOrder;
use crate::{
    Result, StrategyError,
    config::check,
    maker::{OrderChange, Rejections, buy_quote, position_exposure, validate_orders},
};

pub const SYMMETRIC_MAKER_V1: &str = "symmetric_maker_v1";

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SymmetricMakerV1Config {
    pub start_edge: f64,
    pub net_cap: f64,
    pub order_quantity: f64,
    /// false仅用于等待撤单回执的匹配对照，不改变报价或风控。
    pub overlap_improve: bool,
    pub trade_window_ns: i64,
}
impl Default for SymmetricMakerV1Config {
    fn default() -> Self {
        Self {
            start_edge: 0.06,
            net_cap: 5.0,
            order_quantity: 5.0,
            overlap_improve: true,
            trade_window_ns: 0,
        }
    }
}
impl Validate for SymmetricMakerV1Config {
    fn validate(&self) -> pm_contracts::Result<()> {
        check(
            self.start_edge > 0.0 && self.start_edge < 1.0,
            "start_edge",
            "必须位于(0,1)",
        )?;
        check(
            self.order_quantity.is_finite() && self.order_quantity > 0.0,
            "order_quantity",
            "必须为有限正数",
        )?;
        check(
            self.net_cap.is_finite() && self.net_cap >= self.order_quantity,
            "net_cap",
            "必须为有限数且不小于每单数量",
        )?;
        check(self.trade_window_ns >= 0, "trade_window_ns", "不能为负数")
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SymmetricMakerV1State {
    /// 固定物理槽：YES两笔、NO两笔；状态不保存终结历史。
    pub maker_markets: BTreeMap<String, [Option<MakerOrder>; 4]>,
}
impl Validate for SymmetricMakerV1State {
    fn validate(&self) -> pm_contracts::Result<()> {
        validate_orders(
            self.maker_markets
                .iter()
                .map(|(id, orders)| (id, orders.iter().flatten())),
        )
    }
}

pub struct SymmetricMakerV1Strategy {
    pub last_no_trade_reason: Option<&'static str>,
    config: SymmetricMakerV1Config,
    state: SymmetricMakerV1State,
    rejected: Rejections,
}

// 买一为第一档，按 tick 计算距离，允许改善买一。
fn valid_quote_price(price: f64, bid: f64, ask: f64, tick: f64, max_level: u8) -> bool {
    tick > 0.0
        && bid.is_finite()
        && ask.is_finite()
        && bid < ask
        && price >= tick - 1e-12
        && price < ask
        && price < 1.0
        && bid - price <= (f64::from(max_level) - 1.0) * tick + 1e-12
}

// 二次取整及12位小数沿用研究口径；不引入未使用的梯度或平仓参数。
fn quote(fair: f64, raw_fair: f64, bid: f64, ask: f64, tick: f64, edge: f64) -> Option<f64> {
    if ![fair, raw_fair, bid, ask].iter().all(|x| x.is_finite()) {
        return None;
    }
    let raw = ((fair - edge) / tick + 1e-12).floor() * tick;
    // 原始 Edge 只够买一时不加价，仍可在买一排队。
    let best = if raw_fair - (bid + tick) >= edge - 1e-12 {
        bid + tick
    } else {
        bid
    };
    let price = (raw.min(best).min(ask - tick) / tick + 1e-12).floor() * tick;
    let price = (price * 1e12).round() / 1e12;
    (valid_quote_price(price, bid, ask, tick, 5) && raw_fair - price >= edge - 1e-12)
        .then_some(price)
}

impl SymmetricMakerV1Strategy {
    pub fn new(config: SymmetricMakerV1Config) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            last_no_trade_reason: None,
            config,
            state: Default::default(),
            rejected: Rejections::default(),
        })
    }

    /// 使用被拒订单发出时的盘口，避免迟到的拒单回报拦住新报价。
    pub fn suppress_rejected_quote(&mut self, intent: &TradeIntent, until_book_moves: bool) {
        self.rejected.suppress(intent, until_book_moves, false);
    }
    /// 执行层生成最终ID及归一化数量后、分发前登记，保证pending可恢复。
    pub fn register_order(&mut self, id: &str, intent: &TradeIntent) -> Result<()> {
        check(
            intent.quantity <= self.config.order_quantity + 1e-9,
            "maker_intent",
            "新订单超过每单数量",
        )?;
        self.track_order(id, intent)
    }

    /// 恢复时按原始数量登记，不能用新配置拒绝或截断历史订单。
    pub(crate) fn track_order(&mut self, id: &str, intent: &TradeIntent) -> Result<()> {
        let order = MakerOrder::new(id, intent)?;
        let orders = self
            .state
            .maker_markets
            .entry(intent.market_id.clone())
            .or_default();
        check(
            !orders.iter().flatten().any(|o| o.client_order_id == id),
            "client_order_id",
            "不能重复",
        )?;
        let offset = if intent.outcome == Outcome::Yes { 0 } else { 2 };
        let slot = orders[offset..offset + 2]
            .iter_mut()
            .find(|o| o.is_none())
            .ok_or(StrategyError::ConfigMismatch)?;
        *slot = Some(order);
        Ok(())
    }
    /// 先检查存量，再准入新单。待撤单在终态前仍占用方向额度。
    pub fn recheck_limits(&mut self, e: &ExecutionSnapshot) -> [f64; 2] {
        let mut exposure = position_exposure(e);
        let pending = [e.pending_yes_qty, e.pending_no_qty];
        let orders = self
            .state
            .maker_markets
            .entry(e.market_id.clone())
            .or_default();
        for (direction, side) in orders.chunks_mut(2).enumerate() {
            let local: f64 = side.iter().flatten().map(MakerOrder::remaining).sum();
            // 外部账本还可能包含恢复或对账发现的订单。
            exposure[direction] += local.max(pending[direction]);
            for order in side.iter_mut().flatten() {
                if exposure[direction] > self.config.net_cap + 1e-9
                    || order.remaining() > self.config.order_quantity + 1e-9
                {
                    order.retiring = true;
                }
            }
        }
        exposure
    }

    pub fn retiring_orders(&self) -> impl Iterator<Item = &MakerOrder> {
        self.state
            .maker_markets
            .values()
            .flat_map(|orders| orders.iter().flatten())
            .filter(|o| o.retiring)
    }

    pub fn cancel_orders(&self) -> Vec<String> {
        self.retiring_orders()
            .filter(|o| o.acknowledged)
            .map(|o| o.client_order_id.clone())
            .collect()
    }
    /// 数据失效或停止交易只撤存量单，不释放未知订单额度。
    pub fn retire_all(&mut self) {
        for order in self
            .state
            .maker_markets
            .values_mut()
            .flat_map(|o| o.iter_mut().flatten())
        {
            order.retiring = true;
        }
    }
}

impl Strategy for SymmetricMakerV1Strategy {
    type Error = StrategyError;
    fn decide(&mut self, ctx: &DecisionContext) -> Result<Vec<TradeIntent>> {
        let m = &ctx.market;
        let e = &ctx.execution;
        let tick = m.tick_size.ok_or(StrategyError::MissingTickSize)?;
        check(
            e.market_id == m.market_id,
            "market_id",
            "执行快照不属于当前市场",
        )?;
        let exposure = self.recheck_limits(e);
        let orders = self.state.maker_markets.get_mut(&m.market_id).unwrap();
        let remaining = m.expiry_ns.saturating_sub(m.timestamp_ns);
        let available = e.opening_allowed
            && remaining > 0
            && (self.config.trade_window_ns == 0 || remaining <= self.config.trade_window_ns);
        let fair = [ctx.pricing.up_probability, ctx.pricing.down_probability];
        let raw = [
            ctx.pricing.raw_up_probability,
            ctx.pricing.raw_down_probability,
        ];
        let bid = [m.yes_bid, m.no_bid];
        let ask = [m.yes_ask, m.no_ask];
        self.rejected.refresh(m);
        let mut intents = Vec::with_capacity(2);
        let mut suppressed = false;
        let mut collateral = e.free_collateral;
        let start_edge = self.config.start_edge;
        let deep_edges = start_edge - 1e-12..=start_edge + 0.02 + 1e-12;
        for direction in 0..2 {
            let target = available
                .then(|| {
                    quote(
                        fair[direction],
                        raw[direction],
                        bid[direction],
                        ask[direction],
                        tick,
                        start_edge,
                    )
                })
                .flatten();
            let quantity = self.config.order_quantity;
            let outcome = if direction == 0 {
                Outcome::Yes
            } else {
                Outcome::No
            };
            let rejected = target.is_some_and(|price| {
                self.rejected
                    .contains(&m.market_id, outcome, price, quantity)
            });
            let prioritize_bid = !rejected
                && target
                    .is_some_and(|p| p >= bid[direction] - 1e-12 && p * quantity >= 1.0 - 1e-12);
            let offset = direction * 2;
            for order in orders[offset..offset + 2].iter_mut().flatten() {
                // 买一有合格报价时让深单进入撤单流程，补挂仍需通过下方的敞口检查。
                if available
                    && !prioritize_bid
                    && !order.retiring
                    && order.price <= bid[direction] - tick + 1e-12
                    && valid_quote_price(order.price, bid[direction], ask[direction], tick, 6)
                    && deep_edges.contains(&(fair[direction] - order.price))
                    && deep_edges.contains(&(raw[direction] - order.price))
                {
                    continue;
                }
                if target.is_none_or(|p| (p - order.price).abs() > 0.0005) {
                    order.retiring = true;
                }
            }
            let Some(target) = target else { continue };
            let active: Vec<_> = orders[offset..offset + 2].iter().flatten().collect();
            if active.len() >= 2
                || active
                    .iter()
                    .any(|o| !o.retiring || (o.price - target).abs() <= 0.0005)
            {
                continue;
            }
            if let Some(old) = active.first()
                && (!self.config.overlap_improve || target - old.price < tick - 1e-12)
            {
                continue;
            }
            if exposure[direction] + quantity > self.config.net_cap + 1e-9 {
                continue;
            }
            let other = (1 - direction) * 2;
            if orders[other..other + 2]
                .iter()
                .flatten()
                .any(|o| o.remaining() > 1e-9 && target + o.price >= 1.0 - 1e-12)
            {
                continue;
            }
            let cost = quantity * target;
            // Predict 最低买单金额为 1 USDT，不为凑金额增加固定下单量。
            if cost < 1.0 - 1e-12 || cost > collateral + 1e-9 {
                continue;
            }
            if rejected {
                suppressed = true;
                continue;
            }
            collateral -= cost;
            intents.push(buy_quote(
                ctx,
                outcome,
                target,
                quantity,
                start_edge,
                SYMMETRIC_MAKER_V1,
            ));
        }
        self.last_no_trade_reason = intents.is_empty().then_some(if suppressed {
            "maker_rejected_quote_unchanged"
        } else {
            "maker_no_new_quote"
        });
        Ok(intents)
    }
}
impl SymmetricMakerV1Strategy {
    /// 只有成交量变化或正常终态释放槽位才触发重新报价。拒单由执行层处理。
    pub fn apply_order_update(&mut self, update: &OrderUpdate) -> Result<bool> {
        let Some(orders) = self.state.maker_markets.get_mut(&update.market_id) else {
            return Ok(false);
        };
        let Some(slot) = orders.iter_mut().find(|o| {
            o.as_ref()
                .is_some_and(|o| o.client_order_id == update.client_order_id)
        }) else {
            return Ok(false);
        };
        match slot.as_mut().unwrap().apply(update)? {
            OrderChange::Keep(reprice) => Ok(reprice),
            OrderChange::Remove(reprice) => {
                *slot = None;
                Ok(reprice)
            }
        }
    }
}
impl ManagedStrategy for SymmetricMakerV1Strategy {
    type State = SymmetricMakerV1State;
    fn on_order_update(&mut self, update: &OrderUpdate) -> Result<()> {
        self.apply_order_update(update).map(|_| ())
    }
    fn snapshot_state(&self) -> Self::State {
        self.state.clone()
    }
    fn restore_state(&mut self, state: Self::State) -> Result<()> {
        state.validate()?;
        self.state = state;
        Ok(())
    }
}
