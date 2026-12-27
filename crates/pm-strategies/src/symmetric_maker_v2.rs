//! 对称多档买单。按价格保留排队位置，可按盘口量差和净仓分别约束增仓与配平。
use std::collections::BTreeMap;

use pm_contracts::{
    DecisionContext, ExecutionSnapshot, ManagedStrategy, OrderConstraints, OrderUpdate, Outcome,
    Strategy, TradeIntent, Validate,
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
    /// 开仓从买一逐 tick 向上同时报价。未设置时保留原有向下梯队。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub opening_batch_levels: Option<usize>,
    pub order_quantity: f64,
    pub net_cap: f64,
    /// 批量开仓的潜在净敞口上限，计入该侧全部未成交余量。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_open_exposure: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub side_cap: Option<f64>,
    pub max_inflight_per_side: usize,
    pub obi_threshold: Option<f64>,
    pub full_cap_edge: Option<f64>,
    pub reduce_edge: Option<f64>,
    pub reduce_levels: Option<usize>,
    pub flat_tolerance_qty: Option<f64>,
    pub min_pair_profit: Option<f64>,
}

impl Default for SymmetricMakerV2Config {
    fn default() -> Self {
        Self {
            start_edge: 0.03,
            levels: 5,
            opening_batch_levels: None,
            order_quantity: 5.,
            net_cap: 50.,
            max_open_exposure: None,
            side_cap: None,
            max_inflight_per_side: 10,
            obi_threshold: None,
            full_cap_edge: None,
            reduce_edge: None,
            reduce_levels: None,
            flat_tolerance_qty: None,
            min_pair_profit: None,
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
        if let Some(n) = self.opening_batch_levels {
            check(
                matches!(n, 2 | 3) && n <= self.max_inflight_per_side,
                "opening_batch_levels",
                "开仓批次须为 2 或 3 档，且不能超过同向在途上限",
            )?;
            check(
                self.side_cap.is_some()
                    && self.reduce_edge.is_some()
                    && self.full_cap_edge.is_none(),
                "opening_batch_levels",
                "批量开仓需要单边上限和独立减仓，不支持动态净仓额度",
            )?;
        }
        check(
            self.order_quantity.is_finite() && self.order_quantity > 0.,
            "order_quantity",
            "必须为有限正数",
        )?;
        check(
            self.net_cap.is_finite() && self.net_cap >= self.order_quantity,
            "net_cap",
            "必须为有限数且不小于每单数量",
        )?;
        check(
            self.max_open_exposure
                .is_none_or(|v| v.is_finite() && v >= self.net_cap),
            "max_open_exposure",
            "必须为有限数且不小于 net_cap",
        )?;
        check(
            self.side_cap
                .is_none_or(|v| v.is_finite() && v >= self.net_cap),
            "side_cap",
            "必须为有限数且不小于 net_cap",
        )?;
        check(
            self.obi_threshold.is_none_or(|x| (-1.0..=1.0).contains(&x)),
            "obi_threshold",
            "必须位于[-1,1]",
        )?;
        check(
            self.full_cap_edge
                .is_none_or(|x| x > self.start_edge && x < 1.),
            "full_cap_edge",
            "必须大于 start_edge 且小于 1",
        )?;
        check(
            self.reduce_edge.is_none_or(|x| (0.0..1.0).contains(&x)),
            "reduce_edge",
            "必须位于[0,1)",
        )?;
        check(
            self.reduce_levels
                .is_none_or(|n| self.reduce_edge.is_some() && matches!(n, 1 | 3 | 5)),
            "reduce_levels",
            "须指定 reduce_edge，且只支持前 1、3、5 档",
        )?;
        check(
            self.flat_tolerance_qty
                .is_none_or(|q| self.reduce_edge.is_some() && (0.0..self.net_cap).contains(&q)),
            "flat_tolerance_qty",
            "须指定 reduce_edge，且净仓容差必须非负并小于 net_cap",
        )?;
        check(
            self.min_pair_profit
                .is_none_or(|x| self.reduce_edge.is_some() && (0.0..1.0).contains(&x)),
            "min_pair_profit",
            "须指定 reduce_edge，且必须位于[0,1)",
        )
    }
}

#[derive(Clone, Copy, Default)]
struct Target {
    price: f64,
    max_quantity: f64,
}

// 仅缓存最近一次完整决策。恢复账户后必须用新行情重建，不写入快照。
#[derive(Default)]
struct TargetBook {
    levels: [[Target; 5]; 2],
    valid_until: i64,
    reusable: bool,
    capacity: [f64; 3],
    // 首次确认可能与成交同轮到达。合并完回报后再决定能否只核对本单。
    acknowledgements: Vec<(String, bool)>,
}

impl TargetBook {
    fn capacity(e: &ExecutionSnapshot) -> [f64; 3] {
        [e.pending_yes_qty, e.pending_no_qty, e.free_collateral]
    }

    fn acknowledge(&mut self, order: &MakerOrder) {
        if self.reusable {
            self.acknowledgements
                .push((order.client_order_id.clone(), order.retiring));
        }
    }
}

fn quantity(room: f64, limits: OrderConstraints, price: f64) -> f64 {
    // 去掉步长乘法的浮点尾差，避免签名时被识别为超精度数量。
    let q = (floor_quantity(room, limits.quantity_increment) * 1e12).round() / 1e12;
    if q.is_finite() && q >= limits.min_quantity - 1e-12 && price * q >= 1. - 1e-12 {
        q
    } else {
        0.
    }
}

impl SymmetricMakerV2Config {
    fn flat_tolerance(&self) -> f64 {
        self.flat_tolerance_qty.unwrap_or(0.).max(EPS)
    }

    fn reduction_side(&self, e: &ExecutionSnapshot) -> Option<usize> {
        let net = e.yes_position_qty - e.no_position_qty;
        (self.reduce_edge.is_some() && net.abs() > self.flat_tolerance())
            .then_some(usize::from(net > 0.))
    }

    fn edge_cap(&self, edge: f64) -> f64 {
        let Some(full) = self.full_cap_edge else {
            return self.net_cap;
        };
        let fraction = ((edge - self.start_edge) / (full - self.start_edge)).clamp(0., 1.);
        self.order_quantity + (self.net_cap - self.order_quantity) * fraction
    }

    fn obi_allows(&self, ctx: &DecisionContext, side: usize) -> bool {
        let Some(threshold) = self.obi_threshold else {
            return true;
        };
        let m = &ctx.market;
        let extra = ctx
            .execution
            .timestamp_ns
            .saturating_sub(m.timestamp_ns)
            .max(0);
        m.spot_age_ns.saturating_add(extra) <= 500_000_000
            && m.spot_obi.is_some_and(|v| {
                (-1.0..=1.0).contains(&v) && (if side == 0 { v } else { -v }) >= threshold as f32
            })
    }

    // 改善买一的一格也占一个目标。盘口有空档时仍逐 tick 计数。
    fn targets(
        &self,
        ctx: &DecisionContext,
        side: usize,
        position: f64,
        reduce_edge: Option<f64>,
        orders: &[MakerOrder],
    ) -> [Target; 5] {
        let mut result = [Target::default(); 5];
        let m = &ctx.market;
        let limits = m.order_constraints();
        let tick = limits.tick_size;
        let (fair, bid, ask) = if side == 0 {
            (ctx.pricing.up_probability, m.yes_bid, m.yes_ask)
        } else {
            (ctx.pricing.down_probability, m.no_bid, m.no_ask)
        };
        if !(0.0..=1.0).contains(&fair) || !(bid > 0. && bid < ask && ask < 1.) {
            return result;
        }
        let mut ceiling = fair - reduce_edge.unwrap_or(self.start_edge);
        let mut levels = self.levels;
        if reduce_edge.is_some() {
            levels = self.reduce_levels.unwrap_or(levels);
            if let Some(profit) = self.min_pair_profit {
                let Some(cost) = ctx
                    .execution
                    .unpaired_max_cost
                    .filter(|c| *c > 0. && *c < 1.)
                else {
                    return result;
                };
                ceiling = ceiling.min(1. - cost - profit);
            }
        } else if !self.obi_allows(ctx, side) {
            return result;
        }
        let bid_tick = (bid / tick).round();
        if reduce_edge.is_none()
            && let Some(n) = self.opening_batch_levels
        {
            // 只在此模式允许报价碰到本地卖一。交易所按到场盘口判断 Post-only。
            for (i, target) in result.iter_mut().take(n).enumerate() {
                let price = ((bid_tick + i as f64) * tick * 1e12).round() / 1e12;
                if !(price > 0. && price < 1. && price <= ceiling + 1e-10) {
                    break;
                }
                *target = Target {
                    price,
                    max_quantity: self.order_quantity,
                };
            }
            return result;
        }
        let top = (ceiling / tick + 1e-9)
            .floor()
            .min(bid_tick + 1.)
            .min((ask / tick).round() - 1.);
        let mut prior = 0.;
        let mut n = 0;
        for step in 0..=levels {
            let level = top - step as f64;
            let price = (level * tick * 1e12).round() / 1e12;
            if n == levels
                || level < 1.
                || level + levels as f64 <= bid_tick
                || price >= ask
                || price > ceiling + 1e-10
            {
                break;
            }
            let old = orders.iter().find(|o| (o.price - price).abs() < 1e-12);
            let remaining = old
                .filter(|o| !(o.acknowledged && o.retiring))
                .map(MakerOrder::remaining);
            let max_quantity = if reduce_edge.is_some() {
                // 优先保留能配平的在簿余量，新挂单再扣除所有在途占用。
                let room = (-position - prior).max(0.);
                if let Some(q) = remaining.filter(|q| *q <= room + EPS) {
                    prior += q;
                }
                room.min(self.order_quantity)
            } else if self.full_cap_edge.is_some() {
                let room = self.edge_cap(fair - price) - position - prior;
                let q = remaining
                    .filter(|q| *q > EPS && *q <= room + EPS && *q <= self.order_quantity + EPS)
                    .unwrap_or_else(|| {
                        quantity((room + 1e-10).min(self.order_quantity), limits, price)
                    });
                if q <= EPS {
                    continue;
                }
                prior += q;
                q
            } else {
                if position + prior >= self.net_cap - EPS {
                    break;
                }
                prior += old.map_or(self.order_quantity, MakerOrder::remaining);
                self.order_quantity
            };
            result[n] = Target {
                price,
                max_quantity,
            };
            n += 1;
        }
        result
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
    targets: BTreeMap<String, TargetBook>,
    rejected: Rejections,
    pub last_no_trade_reason: Option<&'static str>,
}

impl SymmetricMakerV2Strategy {
    pub fn new(config: SymmetricMakerV2Config) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            state: Default::default(),
            targets: Default::default(),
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
        self.invalidate_targets(&intent.market_id);
        Ok(())
    }

    pub fn suppress_rejected_quote(&mut self, intent: &TradeIntent, until_book_moves: bool) {
        // 同一盘口下改数量不会让被拒的 Post-only 价格变得可挂。
        self.rejected.suppress(
            intent,
            until_book_moves,
            until_book_moves && self.config.full_cap_edge.is_some(),
        );
    }

    pub fn recheck_limits(&mut self, e: &ExecutionSnapshot) -> [f64; 2] {
        if let Some(book) = self.targets.get_mut(&e.market_id)
            && book.capacity != TargetBook::capacity(e)
        {
            book.reusable = false;
        }
        self.recheck_room(e, self.config.reduction_side(e)).0
    }

    fn recheck_room(
        &mut self,
        e: &ExecutionSnapshot,
        reduction_side: Option<usize>,
    ) -> ([f64; 2], [f64; 2]) {
        let mut used = position_exposure(e);
        let cfg = &self.config;
        let pending = [e.pending_yes_qty, e.pending_no_qty];
        let held = [
            e.yes_position_qty + e.rollback_yes_qty,
            e.no_position_qty + e.rollback_no_qty,
        ];
        let mut room = [0.; 2];
        let orders = self
            .state
            .ladder_markets
            .entry(e.market_id.clone())
            .or_default();
        for (s, side) in orders.iter_mut().enumerate() {
            let local: f64 = side.iter().map(MakerOrder::remaining).sum();
            let reserved = local.max(pending[s]);
            // 先按净仓判断撤单触发线，再计入在途量。成交回报可在没有新行情时触发撤单。
            let cap = if cfg.opening_batch_levels.is_some() && used[s] < cfg.net_cap - EPS {
                cfg.max_open_exposure
                    .or(cfg.side_cap)
                    .unwrap_or(cfg.net_cap)
            } else {
                cfg.net_cap
            };
            used[s] += reserved;
            room[s] = cap - used[s];
            if let Some(cap) = cfg.side_cap {
                let mut side_room = cap - held[s] - reserved;
                if reduction_side == Some(s) {
                    // 超出单边上限的部分只允许配平，扣除回滚风险和在途余量。
                    side_room = side_room.max(-used[s]);
                }
                room[s] = room[s].min(side_room);
            }
            for order in side {
                if room[s] < -EPS || order.remaining() > cfg.order_quantity + EPS {
                    order.retiring = true;
                }
            }
        }
        (used, room)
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

    pub fn invalidate_targets(&mut self, market: &str) {
        if let Some(book) = self.targets.get_mut(market) {
            book.reusable = false;
        }
    }

    /// 返回 true 表示本轮只有成功确认，已按最近的有效目标核对，无需重新生成委托。
    pub fn reconcile_acknowledgements(&mut self, market: &str, now: i64) -> bool {
        let Some(book) = self.targets.get_mut(market) else {
            return false;
        };
        if !book.reusable || now >= book.valid_until || book.acknowledgements.is_empty() {
            return false;
        }
        let Some(sides) = self.state.ladder_markets.get_mut(market) else {
            return false;
        };
        for (id, retiring) in book.acknowledgements.drain(..) {
            for (s, orders) in sides.iter_mut().enumerate() {
                if let Some(order) = orders.iter_mut().find(|o| o.client_order_id == id) {
                    order.retiring |= retiring
                        || !book.levels[s].iter().any(|goal| {
                            (goal.price - order.price).abs() < 1e-12
                                && order.remaining() <= goal.max_quantity + EPS
                        });
                    break;
                }
            }
        }
        true
    }

    pub fn retire_all(&mut self) {
        self.targets.clear();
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
        if first && let Some(book) = self.targets.get_mut(market_id) {
            book.acknowledge(order);
        }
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
                    if let Some(book) = self.targets.get_mut(&update.market_id) {
                        if changed {
                            book.reusable = false;
                        } else if first {
                            book.acknowledge(order);
                        }
                    }
                    if first {
                        order.retiring = false;
                    }
                    Ok(changed || first)
                }
                OrderChange::Remove(changed) => {
                    side.swap_remove(i);
                    self.invalidate_targets(&update.market_id);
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
        m.tick_size
            .filter(|v| *v > 0. && *v < 1.)
            .ok_or(StrategyError::MissingTickSize)?;
        let position = position_exposure(e);
        let reduction_side = self.config.reduction_side(e);
        let (used, mut room) = self.recheck_room(e, reduction_side);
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
        let book = self.targets.entry(m.market_id.clone()).or_default();
        book.acknowledgements.clear();
        book.valid_until = m.expiry_ns;
        book.capacity = TargetBook::capacity(e);
        if cfg.obi_threshold.is_some() {
            let until = m
                .timestamp_ns
                .saturating_add(500_000_001)
                .saturating_sub(m.spot_age_ns);
            book.valid_until = book.valid_until.min(until);
        }
        let mut suppressed = false;
        let mut sides = [
            (0, Outcome::Yes, ctx.pricing.up_probability),
            (1, Outcome::No, ctx.pricing.down_probability),
        ];
        // 有单边上限时，先为配平单分配本轮可用资金。
        if cfg.side_cap.is_some() && reduction_side == Some(1) {
            sides.swap(0, 1);
        }
        for (s, outcome, fair) in sides {
            let reducing = reduction_side == Some(s);
            let reduce_edge = cfg.reduce_edge.filter(|_| reducing);
            let dynamic = !reducing && cfg.full_cap_edge.is_some();
            // 同账户未纳入本梯队的挂单没有可靠档位，按全部先成交处理。
            let mut exposure = position[s];
            if dynamic || reducing {
                let tracked: f64 = orders[s].iter().map(MakerOrder::remaining).sum();
                exposure += ([e.pending_yes_qty, e.pending_no_qty][s] - tracked).max(0.);
            }
            let goals = if valid_size
                && e.opening_allowed
                && m.timestamp_ns.max(e.timestamp_ns) < m.expiry_ns
            {
                cfg.targets(ctx, s, exposure, reduce_edge, &orders[s])
            } else {
                [Target::default(); 5]
            };
            book.levels[s] = goals;
            let mut matched = [false; 5];
            for order in &mut orders[s] {
                if let Some(i) = goals
                    .iter()
                    .position(|p| (p.price - order.price).abs() < 1e-12)
                {
                    matched[i] = true;
                    // 仅在还不能发撤单时允许目标价回归。已发撤单必须等终态。
                    if order.remaining() > goals[i].max_quantity + EPS {
                        order.retiring = true;
                    } else if !order.acknowledged && room[s] >= -EPS {
                        order.retiring = false;
                    }
                } else {
                    order.retiring = true;
                }
            }
            let batch = !reducing && cfg.opening_batch_levels.is_some();
            // 一批只发一次。价格移动、拒单或部分成交时保留仍有效的价格，不滚动追加。
            if batch
                && (!orders[s].is_empty()
                    || [e.pending_yes_qty, e.pending_no_qty][s] > EPS
                    || position[s] > cfg.flat_tolerance())
            {
                continue;
            }
            let mut count = orders[s].len();
            let mut sent = 0.;
            if reducing {
                room[s] = room[s].min(-used[s]);
            }
            for (target, present) in goals.into_iter().zip(matched) {
                let price = target.price;
                if price == 0. || count >= cfg.max_inflight_per_side {
                    break;
                }
                if present {
                    continue;
                }
                if !room[s].is_finite() || room[s] <= EPS {
                    break;
                }
                let mut budget = room[s].min(target.max_quantity);
                if dynamic {
                    // 梯队外更优价的撤单在途仍占动态额度，所有价格仍受硬上限约束。
                    let ahead: f64 = orders[s]
                        .iter()
                        .filter(|o| o.price > price)
                        .map(MakerOrder::remaining)
                        .sum();
                    let edge_room = cfg.edge_cap(fair - price) - exposure - ahead - sent;
                    budget = budget.min(edge_room) + 1e-10;
                }
                let qty = quantity(budget, limits, price);
                if batch && qty + EPS < cfg.order_quantity {
                    break;
                }
                if qty <= EPS {
                    if dynamic {
                        continue;
                    }
                    break;
                }
                if price * qty > collateral + 1e-9 {
                    continue;
                }
                if self.rejected.contains(&m.market_id, outcome, price, qty) {
                    suppressed = true;
                    if batch && count == 0 {
                        break;
                    }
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
                room[s] -= qty;
                sent += qty;
                collateral -= price * qty;
                intents.push(buy_quote(
                    ctx,
                    outcome,
                    price,
                    qty,
                    reduce_edge.unwrap_or(cfg.start_edge),
                    SYMMETRIC_MAKER_V2,
                ));
            }
        }
        // 新委托或被截断的候选都会改变下一次可挂数量。
        book.reusable = intents.is_empty() && e.opening_allowed && valid_size;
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
        self.targets.clear();
        self.state = state;
        Ok(())
    }
}
