//! 固定 Edge 的对称多档买单。按价格保留排队位置，反向成交自然抵消净仓。
use std::collections::BTreeMap;

use pm_contracts::{
    DecisionContext, ExecutionSnapshot, ManagedStrategy, OrderUpdate, Outcome, Strategy,
    TradeIntent, Validate,
};
use serde::{Deserialize, Serialize};

use crate::{
    Result, StrategyError,
    config::check,
    kernel::floor_quantity,
    maker::{MakerOrder, OrderChange, Rejections, buy_quote, position_exposure, validate_orders},
};

pub const SYMMETRIC_MAKER_V2: &str = "symmetric_maker_v2";
const EPS: f64 = 1e-8;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SymmetricMakerV2Config {
    pub start_edge: f64,
    pub levels: usize,
    pub order_quantity: f64,
    pub net_cap: f64,
    pub max_inflight_per_side: usize,
}

impl Default for SymmetricMakerV2Config {
    fn default() -> Self {
        Self {
            start_edge: 0.03,
            levels: 5,
            order_quantity: 5.,
            net_cap: 50.,
            max_inflight_per_side: 10,
        }
    }
}

impl Validate for SymmetricMakerV2Config {
    fn validate(&self) -> pm_contracts::Result<()> {
        check(
            (0.0..1.0).contains(&self.start_edge),
            "start_edge",
            "必须位于[0,1)",
        )?;
        check(
            matches!(self.levels, 1 | 3 | 5),
            "levels",
            "只支持前 1、3、5 档",
        )?;
        check(
            self.max_inflight_per_side > 0,
            "max_inflight_per_side",
            "必须大于零",
        )?;
        check(
            self.order_quantity.is_finite() && self.order_quantity > 0.,
            "order_quantity",
            "必须为有限正数",
        )?;
        check(
            self.net_cap.is_finite() && self.net_cap >= self.order_quantity,
            "net_cap",
            "必须为有限数且不小于每单数量",
        )
    }
}

impl SymmetricMakerV2Config {
    // 改善买一的一格也占一个目标。盘口有空档时仍逐 tick 计数。
    fn targets(
        &self,
        fair: f64,
        bid: f64,
        ask: f64,
        tick: f64,
        position: f64,
        orders: &[MakerOrder],
    ) -> [f64; 5] {
        let mut prices = [0.; 5];
        if !(0.0..=1.0).contains(&fair) || !(bid > 0. && bid < ask && ask < 1.) {
            return prices;
        }
        let bid_tick = (bid / tick).round();
        let top = ((fair - self.start_edge) / tick + 1e-9)
            .floor()
            .min(bid_tick + 1.)
            .min((ask / tick).round() - 1.);
        let mut room = self.net_cap - position;
        for (i, slot) in prices[..self.levels].iter_mut().enumerate() {
            let level = top - i as f64;
            let price = (level * tick * 1e12).round() / 1e12;
            if level < 1.
                || level + self.levels as f64 <= bid_tick
                || price >= ask
                || fair - price + 1e-10 < self.start_edge
                || room <= EPS
            {
                break;
            }
            *slot = price;
            // 已排队的价格只占未成交余量，最小金额仅在发新单时检查。
            room -= orders
                .iter()
                .find(|o| (o.price - price).abs() < 1e-12)
                .map_or(self.order_quantity, MakerOrder::remaining);
        }
        prices
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SymmetricMakerV2State {
    // 在途撤单可能跨过多轮换价，不能按目标档数限制物理订单数。
    pub ladder_markets: BTreeMap<String, [Vec<MakerOrder>; 2]>,
}

impl Validate for SymmetricMakerV2State {
    fn validate(&self) -> pm_contracts::Result<()> {
        validate_orders(
            self.ladder_markets
                .iter()
                .map(|(id, sides)| (id, sides.iter().flatten())),
        )
    }
}

pub struct SymmetricMakerV2Strategy {
    config: SymmetricMakerV2Config,
    state: SymmetricMakerV2State,
    rejected: Rejections,
    pub last_no_trade_reason: Option<&'static str>,
}

impl SymmetricMakerV2Strategy {
    pub fn new(config: SymmetricMakerV2Config) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            state: Default::default(),
            rejected: Default::default(),
            last_no_trade_reason: None,
        })
    }

    pub fn max_inflight_per_side(&self) -> usize {
        self.config.max_inflight_per_side
    }

    pub fn register_order(&mut self, id: &str, intent: &TradeIntent) -> Result<()> {
        check(
            intent.quantity <= self.config.order_quantity + EPS
                && intent
                    .limit_price
                    .is_some_and(|p| p * intent.quantity >= 1. - 1e-12),
            "maker_intent",
            "新单不得超过单笔上限且金额须至少为 1 USDT",
        )?;
        self.track_order(id, intent)
    }

    pub(crate) fn track_order(&mut self, id: &str, intent: &TradeIntent) -> Result<()> {
        let order = MakerOrder::new(id, intent)?;
        let sides = self
            .state
            .ladder_markets
            .entry(intent.market_id.clone())
            .or_default();
        check(
            !sides.iter().flatten().any(|o| o.client_order_id == id),
            "client_order_id",
            "不能重复",
        )?;
        let side = &mut sides[usize::from(intent.outcome == Outcome::No)];
        check(
            !side.iter().any(|o| (o.price - order.price).abs() < 1e-12),
            "maker_intent",
            "同向同价订单尚未终结",
        )?;
        side.push(order);
        Ok(())
    }

    pub fn suppress_rejected_quote(&mut self, intent: &TradeIntent, until_book_moves: bool) {
        self.rejected.suppress(intent, until_book_moves);
    }

    pub fn recheck_limits(&mut self, e: &ExecutionSnapshot) -> [f64; 2] {
        let mut used = position_exposure(e);
        let pending = [e.pending_yes_qty, e.pending_no_qty];
        let orders = self
            .state
            .ladder_markets
            .entry(e.market_id.clone())
            .or_default();
        for (s, side) in orders.iter_mut().enumerate() {
            let local: f64 = side.iter().map(MakerOrder::remaining).sum();
            used[s] += local.max(pending[s]);
            for order in side {
                if used[s] > self.config.net_cap + EPS
                    || order.remaining() > self.config.order_quantity + EPS
                {
                    order.retiring = true;
                }
            }
        }
        used
    }

    pub fn retiring_orders(&self) -> impl Iterator<Item = &MakerOrder> {
        self.state
            .ladder_markets
            .values()
            .flatten()
            .flatten()
            .filter(|o| o.retiring)
    }

    pub fn cancel_orders(&self) -> Vec<String> {
        self.retiring_orders()
            .filter(|o| o.acknowledged)
            .map(|o| o.client_order_id.clone())
            .collect()
    }

    pub fn retire_all(&mut self) {
        for order in self.state.ladder_markets.values_mut().flatten().flatten() {
            order.retiring = true;
        }
    }

    /// 已核实的 POST 订单号可以用于撤单，交易所的入簿状态仍由执行账本记录。
    pub fn observe_order_id(&mut self, market_id: &str, id: &str, cancel_pending: bool) -> bool {
        let Some(order) = self
            .state
            .ladder_markets
            .get_mut(market_id)
            .and_then(|sides| sides.iter_mut().flatten().find(|o| o.client_order_id == id))
        else {
            return false;
        };
        let first = !order.acknowledged;
        order.acknowledged = true;
        // 首次拿到 ID 前的待撤意图尚未发送，按同批回报更新后的仓位重算。
        order.retiring = cancel_pending || (!first && order.retiring);
        first
    }

    pub fn apply_order_update(&mut self, update: &OrderUpdate) -> Result<bool> {
        let Some(sides) = self.state.ladder_markets.get_mut(&update.market_id) else {
            return Ok(false);
        };
        for side in sides {
            let Some(i) = side
                .iter()
                .position(|o| o.client_order_id == update.client_order_id)
            else {
                continue;
            };
            let order = &mut side[i];
            let ack = order.acknowledged;
            return match order.apply(update)? {
                OrderChange::Keep(changed) => {
                    let first = !ack && order.acknowledged;
                    if first {
                        order.retiring = false;
                    }
                    Ok(changed || first)
                }
                OrderChange::Remove(changed) => {
                    side.swap_remove(i);
                    Ok(changed)
                }
            };
        }
        Ok(false)
    }
}

impl Strategy for SymmetricMakerV2Strategy {
    type Error = StrategyError;

    fn decide(&mut self, ctx: &DecisionContext) -> Result<Vec<TradeIntent>> {
        let m = &ctx.market;
        let e = &ctx.execution;
        check(
            e.market_id == m.market_id && ctx.pricing.market_id == m.market_id,
            "market_id",
            "定价或执行快照不属于当前市场",
        )?;
        let tick = m
            .tick_size
            .filter(|v| *v > 0. && *v < 1.)
            .ok_or(StrategyError::MissingTickSize)?;
        let position = position_exposure(e);
        let mut used = self.recheck_limits(e);
        let orders = self.state.ladder_markets.get_mut(&m.market_id).unwrap();
        self.rejected.refresh(m);
        let cfg = &self.config;
        let limits = m.order_constraints();
        let valid_size = limits.quantity_increment.is_finite()
            && limits.quantity_increment > 0.
            && limits.min_quantity.is_finite()
            && limits.min_quantity > 0.;
        let mut collateral = e.free_collateral;
        let mut intents = Vec::new();
        let mut suppressed = false;
        for (s, (outcome, fair, bid, ask)) in [
            (
                Outcome::Yes,
                ctx.pricing.up_probability,
                m.yes_bid,
                m.yes_ask,
            ),
            (
                Outcome::No,
                ctx.pricing.down_probability,
                m.no_bid,
                m.no_ask,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let goals = if valid_size
                && e.opening_allowed
                && m.timestamp_ns.max(e.timestamp_ns) < m.expiry_ns
            {
                cfg.targets(fair, bid, ask, tick, position[s], &orders[s])
            } else {
                [0.; 5]
            };
            let mut matched = [false; 5];
            for order in &mut orders[s] {
                if let Some(i) = goals.iter().position(|p| (*p - order.price).abs() < 1e-12) {
                    matched[i] = true;
                    // 仅在还不能发撤单时允许目标价回归。已发撤单必须等终态。
                    if !order.acknowledged
                        && used[s] <= cfg.net_cap + EPS
                        && order.remaining() <= cfg.order_quantity + EPS
                    {
                        order.retiring = false;
                    }
                } else {
                    order.retiring = true;
                }
            }
            let mut count = orders[s].len();
            for (price, present) in goals.into_iter().zip(matched) {
                if price == 0. || count >= cfg.max_inflight_per_side {
                    break;
                }
                if present {
                    continue;
                }
                let room = cfg.net_cap - used[s];
                if !room.is_finite() || room <= EPS {
                    break;
                }
                // 去掉步长乘法的浮点尾差，避免签名时被识别为超精度数量。
                let qty = (floor_quantity(room.min(cfg.order_quantity), limits.quantity_increment)
                    * 1e12)
                    .round()
                    / 1e12;
                if !qty.is_finite() || qty < limits.min_quantity - 1e-12 || price * qty < 1. - 1e-12
                {
                    break;
                }
                if price * qty > collateral + 1e-9 {
                    continue;
                }
                if self.rejected.contains(&m.market_id, outcome, price, qty) {
                    suppressed = true;
                    continue;
                }
                if orders[1 - s]
                    .iter()
                    .any(|o| o.remaining() > EPS && o.price + price >= 1. - 1e-12)
                    || intents.iter().any(|o: &TradeIntent| {
                        o.outcome != outcome && o.limit_price.unwrap() + price >= 1. - 1e-12
                    })
                {
                    continue;
                }
                count += 1;
                used[s] += qty;
                collateral -= price * qty;
                intents.push(buy_quote(
                    ctx,
                    outcome,
                    price,
                    qty,
                    cfg.start_edge,
                    SYMMETRIC_MAKER_V2,
                ));
            }
        }
        self.last_no_trade_reason = intents.is_empty().then_some(if suppressed {
            "maker_rejected_quote_unchanged"
        } else {
            "maker_no_new_quote"
        });
        Ok(intents)
    }
}

impl ManagedStrategy for SymmetricMakerV2Strategy {
    type State = SymmetricMakerV2State;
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
