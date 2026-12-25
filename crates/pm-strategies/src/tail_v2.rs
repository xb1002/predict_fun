//! 双重确认后锁定方向，完全空仓且订单全部终结后可重新选择。执行快照是仓位和在途数量的唯一账本。
use std::collections::{BTreeMap, BTreeSet};

use pm_contracts::{
    DecisionContext, ExecutionSnapshot, ManagedStrategy, MarketSnapshot, OrderEventStatus,
    OrderKind, OrderSide, OrderUpdate, Outcome, QuantityUnit, Strategy, TimeInForce, TradeIntent,
    Validate,
};
use serde::{Deserialize, Serialize};

use crate::{
    Result, StrategyError,
    config::check,
    kernel::floor_quantity,
    maker::{MakerOrder, OrderChange, Rejections, buy_quote, validate_orders},
};

pub const TAIL_V2: &str = "tail_v2";
const ENTRY_QUOTE_TTL_NS: i64 = 500_000_000;
const ENTRY_BOOK_AGE_NS: i64 = 500_000_000;
const ENTRY_SPOT_AGE_NS: i64 = 1_000_000_000;
const RESTING_SPOT_AGE_NS: i64 = 2_000_000_000;
const EPS: f64 = 1e-9;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Taker,
    Maker,
    Mixed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TailV2Config {
    pub execution_mode: ExecutionMode,
    pub probability_threshold: f64,
    pub cancel_probability_threshold: f64,
    pub min_distance_bps: f64,
    pub base_quantity: f64,
    pub max_probability_multiplier: f64,
    pub max_price_multiplier: f64,
    pub max_multiplier_price: f64,
    pub max_maker_order_quantity: f64,
    pub max_taker_batch_quantity: f64,
    pub max_orders_per_batch: usize,
}

impl Default for TailV2Config {
    fn default() -> Self {
        Self {
            execution_mode: ExecutionMode::Mixed,
            probability_threshold: 0.995,
            cancel_probability_threshold: 0.99,
            min_distance_bps: 5.,
            base_quantity: 10.,
            max_probability_multiplier: 2.,
            max_price_multiplier: 3.,
            max_multiplier_price: 0.90,
            max_maker_order_quantity: 500.,
            max_taker_batch_quantity: 1000.,
            max_orders_per_batch: 5,
        }
    }
}

impl Validate for TailV2Config {
    fn validate(&self) -> pm_contracts::Result<()> {
        check(
            self.probability_threshold > 0.5 && self.probability_threshold < 1.,
            "probability_threshold",
            "必须大于 0.5 且小于 1",
        )?;
        check(
            (0.5..=self.probability_threshold).contains(&self.cancel_probability_threshold),
            "cancel_probability_threshold",
            "须介于 0.5 和开仓概率之间",
        )?;
        check(
            self.min_distance_bps.is_finite() && self.min_distance_bps >= 0.,
            "min_distance_bps",
            "必须为非负有限数",
        )?;
        check(
            self.base_quantity > 0. && (self.hard_cap() * 100.).is_finite(),
            "base_quantity",
            "基准份数和总额度须为正有限数",
        )?;
        check(
            self.max_probability_multiplier >= 1. && self.max_price_multiplier >= 1.,
            "max_multiplier",
            "两个倍率上限均须至少为 1",
        )?;
        check(
            (0.01..0.99).contains(&self.max_multiplier_price)
                && (self.max_multiplier_price * 100. - (self.max_multiplier_price * 100.).round())
                    .abs()
                    < EPS,
            "max_multiplier_price",
            "须为 1 到 98 分之间的整分价格",
        )?;
        for (field, quantity) in [
            ("max_maker_order_quantity", self.max_maker_order_quantity),
            ("max_taker_batch_quantity", self.max_taker_batch_quantity),
        ] {
            check(
                quantity.is_finite() && quantity >= 0.01,
                field,
                "须为至少 0.01 的有限份数",
            )?;
        }
        check(
            (1..=5).contains(&self.max_orders_per_batch),
            "max_orders_per_batch",
            "每批只支持 1 至 5 单",
        )
    }
}

// 与回测相同，累计目标及逐档扣减后都按 0.01 份向下取整。
fn shares(qty: f64) -> f64 {
    (qty * 100. + 1e-8).floor() / 100.
}

impl TailV2Config {
    fn hard_cap(&self) -> f64 {
        self.base_quantity * self.max_probability_multiplier * self.max_price_multiplier
    }

    fn target(&self, fair: f64, price: f64) -> f64 {
        let p =
            ((fair - self.probability_threshold) / (1. - self.probability_threshold)).clamp(0., 1.);
        let discount = ((0.99 - price) / (0.99 - self.max_multiplier_price)).clamp(0., 1.);
        let qty = self.base_quantity
            * (1. + (self.max_probability_multiplier - 1.) * p)
            * (1. + (self.max_price_multiplier - 1.) * discount);
        shares(qty)
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct IocOrder {
    quantity: f64,
    filled: f64,
}

// 旧快照只有 IOC 编号，未知余量留在账户占用里，等整批终结后再发下一批。
fn deserialize_ioc<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, IocOrder>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Orders {
        Current(BTreeMap<String, IocOrder>),
        Legacy(BTreeSet<String>),
    }
    Ok(match Orders::deserialize(d)? {
        Orders::Current(orders) => orders,
        Orders::Legacy(ids) => ids
            .into_iter()
            .map(|id| (id, IocOrder::default()))
            .collect(),
    })
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct TailMarket {
    side: Outcome,
    makers: Vec<MakerOrder>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    canceled_makers: Vec<(Outcome, MakerOrder)>,
    maker_target: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replacement_target: Option<f64>,
    #[serde(default)]
    last_cancel_ns: i64,
    late_fill: bool,
    #[serde(deserialize_with = "deserialize_ioc")]
    ioc: BTreeMap<String, IocOrder>,
}

impl TailMarket {
    fn new(side: Outcome) -> Self {
        Self {
            side,
            makers: Vec::new(),
            canceled_makers: Vec::new(),
            maker_target: 0.,
            replacement_target: None,
            last_cancel_ns: 0,
            late_fill: false,
            ioc: BTreeMap::new(),
        }
    }

    fn all_makers(&self) -> impl Iterator<Item = &MakerOrder> {
        self.makers
            .iter()
            .chain(self.canceled_makers.iter().map(|(_, o)| o))
    }

    // 空仓换向后旧单仍可能补报成交。只有旧方向确实还有仓位时才阻止反向加仓。
    fn opposite_fill(&self, e: &ExecutionSnapshot) -> bool {
        let opposite = match self.side {
            Outcome::Yes => e.no_position_qty + e.rollback_no_qty,
            Outcome::No => e.yes_position_qty + e.rollback_yes_qty,
        };
        opposite > 0.
            && self
                .canceled_makers
                .iter()
                .any(|(side, o)| *side != self.side && o.filled > 0.)
    }

    fn can_reselect(&self, e: &ExecutionSnapshot) -> bool {
        self.makers.is_empty()
            && self.ioc.is_empty()
            && e.opening_allowed
            && !e.pending_close
            && [
                e.yes_position_qty,
                e.no_position_qty,
                e.pending_yes_qty,
                e.pending_no_qty,
                e.pending_reduce_yes_qty,
                e.pending_reduce_no_qty,
                e.rollback_yes_qty,
                e.rollback_no_qty,
            ]
            .into_iter()
            .all(|qty| qty == 0.)
    }

    // 两路共享持仓、回滚风险和外部挂单。本地未成交量只占资金，不重复占用对方的份数。
    fn held(&self, e: &ExecutionSnapshot) -> f64 {
        let (position, pending) = match self.side {
            Outcome::Yes => (e.yes_position_qty + e.rollback_yes_qty, e.pending_yes_qty),
            Outcome::No => (e.no_position_qty + e.rollback_no_qty, e.pending_no_qty),
        };
        let makers = self.makers.iter().map(MakerOrder::remaining).sum::<f64>();
        let takers = self
            .ioc
            .values()
            .map(|o| (o.quantity - o.filled).max(0.))
            .sum::<f64>();
        position + (pending - makers - takers).max(0.)
    }

    // 首挂和签名后复核共用同一个目标价。换价时仅有一笔已确认的旧单。
    fn maker_price(&self, m: &MarketSnapshot, existing: &[MakerOrder]) -> Option<f64> {
        let (bid, ask, depth) = match self.side {
            Outcome::Yes => (m.yes_bid, m.yes_ask, m.yes_bid_depth),
            Outcome::No => (m.no_bid, m.no_ask, m.no_bid_depth),
        };
        let tick = m.order_constraints().tick_size;
        let price = match existing {
            [] => bid,
            [old] if old.retiring && (old.price - bid).abs() > EPS => bid,
            [old] if old.acknowledged && !old.retiring => {
                // 旧盘口只有同方向、同价的买一可能是刚撤掉的自身报价。
                if self.last_cancel_ns > 0
                    && m.book_timestamp_ns <= self.last_cancel_ns
                    && self.canceled_makers.last().is_some_and(|(side, order)| {
                        *side == self.side && (order.price - bid).abs() < EPS
                    })
                {
                    return None;
                }
                let external = if (bid - old.price).abs() < EPS {
                    let d = depth?;
                    if d.quantity > old.remaining() + EPS {
                        return None;
                    }
                    d.next_price?
                } else {
                    bid
                };
                if external > old.price + EPS {
                    external
                } else if external > 0. && old.price - external + EPS >= 2. * tick {
                    // Predict 按十进制字符串校验精度，消除浮点加价的尾数。
                    ((external + tick) * 10000.).round() / 10000.
                } else {
                    return None;
                }
            }
            _ => return None,
        };
        (price > 0. && price <= 0.99 && (ask == 0. || price < ask - EPS)).then_some(price)
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TailV2State {
    tail_v2_markets: BTreeMap<String, TailMarket>,
}

impl Validate for TailV2State {
    fn validate(&self) -> pm_contracts::Result<()> {
        for market in self.tail_v2_markets.values() {
            check(
                market.maker_target.is_finite()
                    && market.maker_target >= 0.
                    && match market.replacement_target {
                        Some(target) => {
                            target.is_finite()
                                && target >= 0.
                                && matches!(market.makers.as_slice(), [old, new] if old.acknowledged && !new.acknowledged && old.price != new.price)
                        }
                        None => market.makers.iter().filter(|o| !o.retiring).count() <= 1,
                    }
                    && market.ioc.len() <= 5
                    && !market.ioc.contains_key("")
                    && market.ioc.values().all(|o| {
                        o.quantity.is_finite()
                            && o.quantity >= 0.
                            && o.filled.is_finite()
                            && o.filled >= 0.
                    })
                    && market
                        .all_makers()
                        .all(|o| !market.ioc.contains_key(&o.client_order_id)),
                "tail_v2_markets",
                "订单或挂单额度无效",
            )?;
        }
        validate_orders(
            self.tail_v2_markets
                .iter()
                .map(|(id, m)| (id, m.all_makers())),
        )
    }
}

/// 每笔挂单仅在首次发起撤回时生成诊断。
#[derive(Debug)]
pub struct MakerWithdrawal {
    pub client_order_id: String,
    pub reason: &'static str,
    pub fair: Option<f64>,
}

pub(crate) fn retire(
    order: &mut MakerOrder,
    message: &mut Vec<MakerWithdrawal>,
    reason: &'static str,
    fair: Option<f64>,
) {
    if !order.retiring {
        order.retiring = true;
        message.push(MakerWithdrawal {
            client_order_id: order.client_order_id.clone(),
            reason,
            fair,
        });
    }
}

pub struct TailV2Strategy {
    withdrawal: Vec<MakerWithdrawal>,
    config: TailV2Config,
    entry_book_age_ns: i64,
    resting_spot_age_ns: i64,
    state: TailV2State,
    rejected: Rejections,
    // 准备中的新单仍须双重确认，已派发挂单按撤单阈值处理。
    pub entry_confirmed: bool,
    pub last_no_trade_reason: Option<&'static str>,
}

impl TailV2Strategy {
    pub fn new(config: TailV2Config) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            withdrawal: Vec::new(),
            config,
            entry_book_age_ns: ENTRY_BOOK_AGE_NS,
            resting_spot_age_ns: ENTRY_SPOT_AGE_NS,
            state: Default::default(),
            rejected: Default::default(),
            entry_confirmed: false,
            last_no_trade_reason: None,
        })
    }

    pub fn set_input_limits(&mut self, max_book_age_ns: i64, max_spot_age_ns: i64) {
        self.entry_book_age_ns = max_book_age_ns.min(ENTRY_BOOK_AGE_NS);
        self.resting_spot_age_ns = max_spot_age_ns.min(RESTING_SPOT_AGE_NS);
    }

    pub fn has_resting_maker(&self, market: &str) -> bool {
        self.state
            .tail_v2_markets
            .get(market)
            .is_some_and(|m| m.makers.iter().any(|o| !o.retiring))
    }

    /// 本地尚未派发的委托须重新核对外部买一及目标价。
    pub fn moved_maker(&self, m: &MarketSnapshot) -> Option<&str> {
        let market = self.state.tail_v2_markets.get(&m.market_id)?;
        let (order, existing) = market.makers.split_last()?;
        (!order.retiring
            && !order.acknowledged
            && market
                .maker_price(m, existing)
                .is_none_or(|p| (p - order.price).abs() > EPS))
        .then_some(order.client_order_id.as_str())
    }

    /// 即使仍可挂单，卖一消失或该档已买足也要单独拦住未派发的 IOC。
    pub fn can_dispatch_ioc(&self, ctx: &DecisionContext, price: f64) -> bool {
        let Some(market) = self.state.tail_v2_markets.get(&ctx.market.market_id) else {
            return false;
        };
        let (ask, fair) = match market.side {
            Outcome::Yes => (ctx.market.yes_ask, ctx.pricing.up_probability),
            Outcome::No => (ctx.market.no_ask, ctx.pricing.down_probability),
        };
        ask > 0.
            && ask <= price
            && market.held(&ctx.execution) + EPS < self.config.target(fair, price)
    }

    /// 仅为复核已有挂单放宽盘口门禁，新单仍按原时限检查。
    pub fn snapshot_limits_ns(&self, market: &str) -> (i64, i64) {
        if self.has_resting_maker(market) {
            // 同步盘口长时间不变不影响持有。失同步、断流、空簿仍由行情层拦截。
            (i64::MAX, self.resting_spot_age_ns)
        } else {
            (
                self.entry_book_age_ns,
                self.resting_spot_age_ns.min(ENTRY_SPOT_AGE_NS),
            )
        }
    }

    /// 分别返回新单和已有挂单的失效时刻。定价到期即失效，输入年龄允许等于上限。
    pub fn quote_deadlines_ns(&self, m: &MarketSnapshot, priced_ns: i64) -> (i64, i64) {
        let common = m.expiry_ns.min(age_deadline(
            m.timestamp_ns,
            m.spot_age_ns,
            self.resting_spot_age_ns,
        ));
        let entry = common
            .min(age_deadline(
                m.timestamp_ns,
                m.spot_age_ns,
                ENTRY_SPOT_AGE_NS,
            ))
            .min(priced_ns.saturating_add(ENTRY_QUOTE_TTL_NS))
            .min(age_deadline(
                m.timestamp_ns,
                m.book_age_ns,
                self.entry_book_age_ns,
            ));
        (entry, common)
    }

    pub fn locked_side(&self, market: &str) -> Option<Outcome> {
        self.state.tail_v2_markets.get(market).map(|m| m.side)
    }

    pub fn lock_side(&mut self, market: &str, side: Outcome) -> Result<()> {
        let m = self
            .state
            .tail_v2_markets
            .entry(market.into())
            .or_insert_with(|| TailMarket::new(side));
        check(m.side == side, "outcome", "订单方向与当前锁定方向不一致")?;
        Ok(())
    }

    pub fn register_order(&mut self, id: &str, intent: &TradeIntent) -> Result<()> {
        self.track_order(id, intent, false)
    }

    // 恢复时委托已经发出，不能按新配置丢弃旧单或假设回放顺序就是换价顺序。
    pub(crate) fn track_order(
        &mut self,
        id: &str,
        intent: &TradeIntent,
        replay: bool,
    ) -> Result<()> {
        intent.validate()?;
        check(
            !id.is_empty()
                && intent.reason == TAIL_V2
                && intent.side == OrderSide::Buy
                && intent.quantity_unit == QuantityUnit::Base
                && intent
                    .limit_price
                    .is_some_and(|p| p > 0. && p < 1. && p * intent.quantity >= 1. - EPS),
            "tail_v2_intent",
            "只接受本策略生成的买单",
        )?;
        let maker = match (intent.order_kind, intent.time_in_force, intent.post_only) {
            (OrderKind::Market, TimeInForce::Ioc, false) => None,
            (OrderKind::Limit, TimeInForce::Gtc, true) => Some(MakerOrder::new(id, intent)?),
            _ => return Err(StrategyError::ConflictingOrder),
        };
        self.lock_side(&intent.market_id, intent.outcome)?;
        let market = self
            .state
            .tail_v2_markets
            .get_mut(&intent.market_id)
            .unwrap();
        check(
            !market.ioc.contains_key(id) && !market.all_makers().any(|o| o.client_order_id == id),
            "client_order_id",
            "不能重复",
        )?;
        if let Some(order) = maker {
            let target = self
                .config
                .target(intent.fair.unwrap_or_default(), order.price);
            if replay {
                market.maker_target = target;
                for old in &mut market.makers {
                    old.retiring = true;
                }
            } else {
                check(
                    order.quantity <= self.config.max_maker_order_quantity + EPS,
                    "maker",
                    "超过单笔份数上限",
                )?;
                match market.makers.as_slice() {
                    [] => market.maker_target = target,
                    [old] if (old.price - order.price).abs() > EPS && old.retiring => {
                        market.maker_target = target
                    }
                    [old] if (old.price - order.price).abs() > EPS && old.acknowledged => {
                        market.replacement_target = Some(target)
                    }
                    _ => return Err(StrategyError::ConflictingOrder),
                }
            }
            market.makers.push(order);
        } else {
            let total = market.ioc.values().map(|o| o.quantity).sum::<f64>() + intent.quantity;
            check(
                if replay {
                    market.ioc.len() < 5
                } else {
                    market.ioc.len() < self.config.max_orders_per_batch
                        && total <= self.config.max_taker_batch_quantity + EPS
                },
                "ioc",
                "超过单批笔数或份数上限",
            )?;
            market.ioc.insert(
                id.into(),
                IocOrder {
                    quantity: intent.quantity,
                    filled: 0.,
                },
            );
        }
        Ok(())
    }

    pub fn apply_order_update(&mut self, u: &OrderUpdate) -> Result<bool> {
        let Some(m) = self.state.tail_v2_markets.get_mut(&u.market_id) else {
            return Ok(false);
        };
        if let Some(order) = m.ioc.get_mut(&u.client_order_id) {
            if matches!(
                u.status,
                OrderEventStatus::Submitted
                    | OrderEventStatus::Accepted
                    | OrderEventStatus::PartiallyFilled
            ) {
                let previous = order.filled;
                if u.fill_correction.is_some() || u.filled_quantity > previous {
                    order.filled = u.filled_quantity;
                }
                return Ok((order.filled - previous).abs() > EPS);
            }
            m.ioc.remove(&u.client_order_id);
            return Ok(m.ioc.is_empty()
                && (u.reason == "noMarketMatch"
                    || !matches!(
                        u.status,
                        OrderEventStatus::Denied | OrderEventStatus::Rejected
                    )));
        }
        let Some(i) = m
            .makers
            .iter()
            .position(|o| o.client_order_id == u.client_order_id)
        else {
            // Predict 补报成交时仍可保留 Canceled。只认已撤挂单的新增成交，忽略 IOC 二次确认。
            if let Some((_, old)) = m
                .canceled_makers
                .iter_mut()
                .find(|(_, o)| o.client_order_id == u.client_order_id)
            {
                let previous = old.filled;
                old.apply(u)?;
                m.late_fill |= old.filled > previous + EPS;
                return Ok((old.filled - previous).abs() > EPS);
            }
            return Ok(false);
        };
        let previous = m.makers[i].filled;
        let change = m.makers[i].apply(u)?;
        let filled = m.makers[i].filled > previous + EPS;
        m.late_fill |= m.makers[i].retiring && filled;
        if let Some(target) = m.replacement_target
            && let [old, new] = m.makers.as_mut_slice()
        {
            if i == 1 && (new.acknowledged || filled) {
                if !new.retiring || filled {
                    retire(old, &mut self.withdrawal, "replacement_accepted", None);
                    m.maker_target = target;
                }
                m.replacement_target = None;
            } else if i == 0 && filled {
                retire(new, &mut self.withdrawal, "original_maker_filled", None);
                m.replacement_target = None;
            } else if matches!(change, OrderChange::Remove(_)) {
                if i == 0 {
                    m.maker_target = target;
                }
                m.replacement_target = None;
            }
        }
        match change {
            OrderChange::Keep(changed) => Ok(changed),
            OrderChange::Remove(changed) => {
                let order = m.makers.remove(i);
                if matches!(
                    u.status,
                    OrderEventStatus::Canceled | OrderEventStatus::Expired
                ) {
                    // 乱序回放时也要让末项与最近一次撤单时间对应。
                    if u.ts_init_ns >= m.last_cancel_ns || m.canceled_makers.is_empty() {
                        m.last_cancel_ns = u.ts_init_ns;
                        m.canceled_makers.push((m.side, order));
                    } else {
                        let before_last = m.canceled_makers.len() - 1;
                        m.canceled_makers.insert(before_last, (m.side, order));
                    }
                }
                Ok(changed)
            }
        }
    }

    pub fn within_cap(&self, e: &ExecutionSnapshot) -> bool {
        e.opening_allowed
            && self
                .state
                .tail_v2_markets
                .get(&e.market_id)
                .is_none_or(|m| !m.opposite_fill(e) && m.held(e) + EPS < self.config.hard_cap())
    }

    pub fn recheck_limits(&mut self, e: &ExecutionSnapshot) {
        let Some(m) = self.state.tail_v2_markets.get_mut(&e.market_id) else {
            return;
        };
        let held = m.held(e);
        let opposite_fill = m.opposite_fill(e);
        let late_fill = std::mem::take(&mut m.late_fill);
        for (i, order) in m.makers.iter_mut().enumerate() {
            let target = if i == 1 {
                m.replacement_target.unwrap_or(m.maker_target)
            } else {
                m.maker_target
            };
            if !e.opening_allowed
                || self.config.execution_mode == ExecutionMode::Taker
                || opposite_fill
                || (late_fill && held + order.remaining() > target + EPS)
            {
                retire(
                    order,
                    &mut self.withdrawal,
                    "position_or_account_risk",
                    None,
                );
            } else if held + EPS >= target.min(self.config.hard_cap()) {
                retire(order, &mut self.withdrawal, "target_reached", None);
            }
        }
    }

    pub fn take_withdrawal(&mut self) -> Option<MakerWithdrawal> {
        self.withdrawal.pop()
    }

    pub fn retiring_orders(&self) -> impl Iterator<Item = &MakerOrder> {
        self.state
            .tail_v2_markets
            .values()
            .flat_map(|m| &m.makers)
            .filter(|o| o.retiring)
    }

    pub fn retire_all(&mut self) {
        self.entry_confirmed = false;
        for m in self.state.tail_v2_markets.values_mut() {
            for o in &mut m.makers {
                retire(o, &mut self.withdrawal, "withdraw", None);
            }
        }
    }

    pub fn suppress_rejected_quote(&mut self, intent: &TradeIntent, until_book_moves: bool) {
        self.rejected
            .suppress(intent, until_book_moves, until_book_moves);
    }
}

pub(crate) fn age_deadline(timestamp: i64, age: i64, limit: i64) -> i64 {
    timestamp
        .saturating_sub(age)
        .saturating_add(limit)
        .saturating_add(1)
}

impl Strategy for TailV2Strategy {
    type Error = StrategyError;

    fn decide(&mut self, ctx: &DecisionContext) -> Result<Vec<TradeIntent>> {
        self.evaluate(ctx, true)
    }
}

impl TailV2Strategy {
    /// 模型切换时只复核已有挂单，不产生新意图或锁定新方向。
    pub fn recheck_resting(&mut self, ctx: &DecisionContext) -> Result<()> {
        self.entry_confirmed = false;
        self.recheck_on_timer(ctx)
    }

    /// 复核可以否决尚未派发的信号，不能生成新单、重新确认或切换方向。
    pub fn recheck_on_timer(&mut self, ctx: &DecisionContext) -> Result<()> {
        self.evaluate(ctx, false).map(|_| ())
    }

    fn evaluate(&mut self, ctx: &DecisionContext, allow_entry: bool) -> Result<Vec<TradeIntent>> {
        let (m, p, e) = (&ctx.market, &ctx.pricing, &ctx.execution);
        check(
            e.market_id == m.market_id && p.market_id == m.market_id,
            "market_id",
            "快照须属于同一市场",
        )?;
        self.last_no_trade_reason = None;
        self.recheck_limits(e);
        self.rejected.refresh(m);
        let cfg = &self.config;
        let preferred = if p.up_probability >= p.down_probability {
            Outcome::Yes
        } else {
            Outcome::No
        };
        let side = match self.state.tail_v2_markets.get(&m.market_id) {
            Some(market) if !market.can_reselect(e) => market.side,
            _ => preferred,
        };
        let (fair, bid, ask, sign) = match side {
            Outcome::Yes => (p.up_probability, m.yes_bid, m.yes_ask, 1.),
            Outcome::No => (p.down_probability, m.no_bid, m.no_ask, -1.),
        };
        let now = e.timestamp_ns.max(m.timestamp_ns);
        let (entry_until, rest_until) = self.quote_deadlines_ns(m, p.timestamp_ns);
        let limits = m.order_constraints();
        let valid = self.within_cap(e)
            && [
                e.free_collateral,
                e.yes_position_qty,
                e.no_position_qty,
                e.pending_yes_qty,
                e.pending_no_qty,
                e.rollback_yes_qty,
                e.rollback_no_qty,
            ]
            .into_iter()
            .all(|n| n.is_finite() && n >= 0.)
            && p.timestamp_ns <= now
            && m.book_age_ns >= 0
            && m.spot_age_ns >= 0
            && now < rest_until
            && (0.0..=1.0).contains(&fair)
            && m.spot.is_finite()
            && m.spot > 0.
            && m.strike.is_finite()
            && m.strike > 0.
            && (0.0..1.0).contains(&bid)
            && (0.0..1.0).contains(&ask)
            && (bid > 0. || ask > 0.)
            && (ask == 0. || bid < ask)
            && limits.tick_size > 0.
            && limits.tick_size <= 0.01
            && limits.quantity_increment > 0.
            && limits.quantity_increment.is_finite()
            && limits.min_quantity > 0.
            && limits.min_quantity.is_finite();
        if let Some(market) = self.state.tail_v2_markets.get_mut(&m.market_id) {
            for o in &mut market.makers {
                if !valid {
                    retire(o, &mut self.withdrawal, "invalid_input", None);
                } else if fair < cfg.cancel_probability_threshold {
                    retire(o, &mut self.withdrawal, "fair_below_threshold", Some(fair));
                }
            }
        }
        let can_take = cfg.execution_mode != ExecutionMode::Maker && ask > 0. && ask <= 0.99;
        let can_make = cfg.execution_mode != ExecutionMode::Taker && bid > 0.;
        let distance = sign * (m.spot - m.strike) / m.strike * 10_000.;
        let reason = if !valid || now >= entry_until {
            Some("tail_input_unavailable")
        } else if fair < cfg.probability_threshold {
            Some("tail_probability")
        } else if !distance.is_finite() || distance < cfg.min_distance_bps {
            Some("tail_distance")
        } else if !can_take && !can_make {
            Some("tail_book_side_missing")
        } else {
            None
        };
        if !allow_entry {
            self.entry_confirmed &= reason.is_none();
            self.last_no_trade_reason = Some("tail_resting_recheck");
            return Ok(vec![]);
        }
        self.entry_confirmed = reason.is_none();
        if reason.is_some() {
            self.last_no_trade_reason = reason;
            return Ok(vec![]);
        }
        let market = self
            .state
            .tail_v2_markets
            .entry(m.market_id.clone())
            .or_insert_with(|| TailMarket::new(side));
        market.side = side;
        let held = market.held(e);
        let mut batch_qty = 0.;
        let mut collateral = e.free_collateral;
        let mut intents = Vec::new();
        let mut plan = |price: f64, taker: bool| {
            let remaining = cfg.target(fair, price) - held;
            let quantity = if taker {
                remaining.min(cfg.max_taker_batch_quantity) - batch_qty
            } else {
                remaining.min(cfg.max_maker_order_quantity)
            };
            let available = shares(quantity.min(collateral / price));
            if available <= 0. || !available.is_finite() {
                return None;
            }
            // 大额数量也须能按 Predict SDK 的五位有效数字原样签名。
            let step = limits
                .quantity_increment
                .max(0.01)
                .max(10_f64.powf(available.log10().floor() - 4.));
            let qty = (floor_quantity(available, step) * 100.).round() / 100.;
            if !qty.is_finite()
                || qty < limits.min_quantity
                || price * qty < 1. - EPS
                || self.rejected.contains(&m.market_id, side, price, qty)
            {
                return None;
            }
            let mut intent = buy_quote(ctx, side, price, qty, cfg.probability_threshold, TAIL_V2);
            intent.bid = (bid > 0.).then_some(bid);
            intent.ask = (ask > 0.).then_some(ask);
            if taker {
                intent.order_kind = OrderKind::Market;
                intent.time_in_force = TimeInForce::Ioc;
                intent.post_only = false;
                batch_qty += qty;
            }
            collateral -= qty * price;
            Some(intent)
        };
        if can_take && market.ioc.is_empty() {
            for cent in ((cfg.max_multiplier_price * 100.).round() as u32..=99).rev() {
                let price = f64::from(cent) / 100.;
                if price < ask || intents.len() == cfg.max_orders_per_batch {
                    break;
                }
                if let Some(order) = plan(price, true) {
                    intents.push(order);
                }
            }
        }
        if can_make
            && let Some(price) = market.maker_price(m, &market.makers)
            && let Some(order) = plan(price, false)
        {
            intents.push(order);
        }
        if intents.is_empty() {
            self.last_no_trade_reason = Some("tail_no_room_or_quote_unchanged");
        }
        Ok(intents)
    }
}

impl ManagedStrategy for TailV2Strategy {
    type State = TailV2State;

    fn on_order_update(&mut self, update: &OrderUpdate) -> Result<()> {
        self.apply_order_update(update).map(|_| ())
    }
    fn snapshot_state(&self) -> Self::State {
        self.state.clone()
    }
    fn restore_state(&mut self, state: Self::State) -> Result<()> {
        state.validate()?;
        self.entry_confirmed = false;
        self.withdrawal.clear();
        self.state = state;
        Ok(())
    }
}
