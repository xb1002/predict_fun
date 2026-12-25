//! 尾盘 V3。入场门槛、价格曲线和已有挂单的撤单门槛各自独立。
use crate::{
    Result, StrategyError,
    kernel::floor_quantity,
    maker::{MakerOrder, OrderChange, Rejections, buy_quote, validate_orders},
    tail_v2::{MakerWithdrawal, age_deadline, retire},
};
use pm_contracts::{
    BidDepth, DecisionContext, ExecutionSnapshot, ManagedStrategy, MarketSnapshot,
    OrderEventStatus, OrderKind, OrderSide, OrderUpdate, Outcome, QuantityUnit, Strategy,
    TimeInForce, TradeIntent, Validate,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

use crate::config::check;
pub use crate::tail_v2::ExecutionMode;

pub const TAIL_V3: &str = "tail_v3";
const EPS: f64 = 1e-9;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TailV3Config {
    pub execution_mode: ExecutionMode,
    pub probability_threshold: f64,
    pub min_distance_bps: f64,
    pub base_quantity: f64,
    pub max_multiplier: f64,
    pub maker_cancel_probability_tolerance: f64,
    pub maker_keep_multiplier: f64,
}

impl Default for TailV3Config {
    fn default() -> Self {
        Self {
            execution_mode: ExecutionMode::Mixed,
            probability_threshold: 0.90,
            min_distance_bps: 5.,
            base_quantity: 5.,
            max_multiplier: 3.,
            maker_cancel_probability_tolerance: 0.005,
            maker_keep_multiplier: 1.5,
        }
    }
}

impl Validate for TailV3Config {
    fn validate(&self) -> pm_contracts::Result<()> {
        check(
            (0.90..=1.).contains(&self.probability_threshold),
            "probability_threshold",
            "须在 [0.90, 1] 内",
        )?;
        check(
            self.min_distance_bps.is_finite() && self.min_distance_bps >= 0.,
            "min_distance_bps",
            "须为非负有限值",
        )?;
        check(
            self.base_quantity.is_finite()
                && self.base_quantity > 0.
                && (self.base_quantity * self.max_multiplier).is_finite(),
            "base_quantity",
            "基础数量与目标数量须为正有限值",
        )?;
        check(
            (1.0..=4.).contains(&self.max_multiplier) && (2. * self.max_multiplier).fract() == 0.,
            "max_multiplier",
            "须在 1 到 4 倍之间，步长 0.5",
        )?;
        check(
            (0.0..self.probability_threshold).contains(&self.maker_cancel_probability_tolerance),
            "maker_cancel_probability_tolerance",
            "须非负且低于入场概率",
        )?;
        check(
            self.maker_keep_multiplier.is_finite() && self.maker_keep_multiplier >= 1.,
            "maker_keep_multiplier",
            "须为不小于 1 的有限值",
        )
    }
}

impl TailV3Config {
    /// 报价 q 以美元计。由 q ≤ 2p−1 反推最低概率，等于撤单线时仍可保留。
    pub fn cancel_probability(&self, price: f64) -> f64 {
        self.probability_threshold.max((1. + price) / 2.) - self.maker_cancel_probability_tolerance
    }

    fn target(&self, tier: u8) -> f64 {
        self.base_quantity * (1. + 0.5 * f64::from(tier))
    }
}

/// 内部价格与折算单位为美分。仅在得到每批 IOC 的委托限价时向下取整。
struct Curve {
    cap: f64,
    divisor: f64,
    last: u8,
}

impl Curve {
    fn new(cfg: &TailV3Config, fair: f64) -> Self {
        let p = fair * 100.;
        Self {
            cap: p - (100. - p).clamp(0.5, 10.),
            divisor: 1. + (4. * (99.5 - p)).clamp(0., 2.) + 2. * (99. - p).clamp(0., 9.) / 9.,
            last: ((cfg.max_multiplier - 1.) * 2.) as u8,
        }
    }

    fn tier(&self, price: f64) -> Option<u8> {
        let extra = self.cap - price * 100.;
        (price > 0. && price <= 0.99 + EPS && extra >= -1e-10)
            .then(|| ((extra / self.divisor + 1e-11).floor() as u8).min(self.last))
    }

    fn limit(&self, tier: u8) -> f64 {
        (self.cap - f64::from(tier) * self.divisor + 1e-10).floor() / 100.
    }
}

const MAX_IOC: usize = 5;
const BOOK_TTL: i64 = 500_000_000;
const SPOT_TTL: i64 = 1_000_000_000;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    #[default]
    Opening,
    /// 撤原方向挂单并等待已派发的原方向订单全部终结。
    Draining,
    /// 本场只允许减少原方向净仓，即使仓位归零也不重开。
    Hedging,
}

fn opposite(side: Outcome) -> Outcome {
    match side {
        Outcome::Yes => Outcome::No,
        Outcome::No => Outcome::Yes,
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Ioc {
    price: f64,
    quantity: f64,
    filled: f64,
}
impl Ioc {
    fn remaining(&self) -> f64 {
        (self.quantity - self.filled).max(0.)
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Market {
    original: Outcome,
    phase: Phase,
    maker: Option<MakerOrder>,
    maker_target: f64,
    ioc: BTreeMap<String, Ioc>,
    last_cancel: Option<(Outcome, f64, f64, i64)>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TailV3State {
    tail_v3_markets: BTreeMap<String, Market>,
}

impl Validate for TailV3State {
    fn validate(&self) -> pm_contracts::Result<()> {
        let mut ids = BTreeSet::new();
        for m in self.tail_v3_markets.values() {
            check(
                m.maker_target.is_finite()
                    && m.maker_target >= 0.
                    && m.maker
                        .as_ref()
                        .is_none_or(|o| m.maker_target > 0. && ids.insert(&o.client_order_id))
                    && m.last_cancel.is_none_or(|(_, price, qty, ns)| {
                        price > 0. && price < 1. && qty.is_finite() && qty > 0. && ns >= 0
                    })
                    && m.ioc.len() <= MAX_IOC
                    && m.ioc.iter().all(|(id, o)| {
                        !id.is_empty()
                            && ids.insert(id)
                            && o.price > 0.
                            && o.price < 1.
                            && o.quantity.is_finite()
                            && o.quantity > 0.
                            && (0.0..=o.quantity).contains(&o.filled)
                    }),
                "tail_v3_markets",
                "订单或挂单额度无效",
            )?;
        }
        validate_orders(
            self.tail_v3_markets
                .iter()
                .map(|(id, m)| (id, m.maker.iter())),
        )
    }
}

/// 仅用确认仓位和外部占用计算公共额度。策略自己的两条通道各管剩余委托。
struct Inventory {
    held: f64,
    room: f64,
}

impl Market {
    fn new(original: Outcome, phase: Phase) -> Self {
        Self {
            original,
            phase,
            maker: None,
            maker_target: 0.,
            ioc: BTreeMap::new(),
            last_cancel: None,
        }
    }
    fn side(&self) -> Outcome {
        if self.phase == Phase::Hedging {
            opposite(self.original)
        } else {
            self.original
        }
    }
    fn busy(&self) -> bool {
        self.maker.is_some() || !self.ioc.is_empty()
    }
    fn reserved(&self) -> f64 {
        self.ioc.values().map(Ioc::remaining).sum()
    }
    fn inventory(&self, e: &ExecutionSnapshot) -> Inventory {
        let (held, other, rollback, pending, opposite_pending) = match self.side() {
            Outcome::Yes => (
                e.yes_position_qty,
                e.no_position_qty,
                e.rollback_yes_qty,
                e.pending_yes_qty,
                e.pending_no_qty,
            ),
            Outcome::No => (
                e.no_position_qty,
                e.yes_position_qty,
                e.rollback_no_qty,
                e.pending_no_qty,
                e.pending_yes_qty,
            ),
        };
        let local = self.maker.as_ref().map_or(0., MakerOrder::remaining) + self.reserved();
        let used = held + rollback + (pending - local).max(0.);
        let room = if !e.opening_allowed
            || e.pending_close
            || e.pending_reduce_yes_qty > 0.
            || e.pending_reduce_no_qty > 0.
            || opposite_pending > EPS
            || self.phase == Phase::Draining
        {
            0.
        } else if self.phase == Phase::Hedging {
            (other - used).max(0.)
        } else if other > EPS {
            0.
        } else {
            f64::INFINITY
        };
        Inventory { held: used, room }
    }
    fn cancel(
        &mut self,
        events: &mut Vec<MakerWithdrawal>,
        reason: &'static str,
        fair: Option<f64>,
    ) {
        if let Some(o) = &mut self.maker {
            retire(o, events, reason, fair);
        }
    }
    fn check_quantity(
        &mut self,
        cfg: &TailV3Config,
        e: &ExecutionSnapshot,
        events: &mut Vec<MakerWithdrawal>,
    ) {
        let Some(o) = &self.maker else { return };
        let inv = self.inventory(e);
        if cfg.execution_mode == ExecutionMode::Taker
            || (self.phase == Phase::Hedging && cfg.execution_mode != ExecutionMode::Maker)
            || inv.room + EPS < o.remaining()
            || inv.room <= EPS
        {
            self.cancel(events, "position_or_account_risk", None);
        } else if inv.held + EPS >= self.maker_target
            || inv.held + o.remaining() > cfg.maker_keep_multiplier * self.maker_target + EPS
        {
            self.cancel(events, "target_reached", None);
        }
    }
}

struct Quote {
    side: Outcome,
    fair: f64,
    bid: f64,
    ask: f64,
    depth: Option<BidDepth>,
    tick: f64,
    distance: f64,
    curve: Curve,
}

impl Quote {
    fn new(ctx: &DecisionContext, side: Outcome, cfg: &TailV3Config) -> Self {
        let (m, p) = (&ctx.market, &ctx.pricing);
        let (fair, bid, ask, depth, sign) = match side {
            Outcome::Yes => (p.up_probability, m.yes_bid, m.yes_ask, m.yes_bid_depth, 1.),
            Outcome::No => (p.down_probability, m.no_bid, m.no_ask, m.no_bid_depth, -1.),
        };
        Self {
            side,
            fair,
            bid,
            ask,
            depth,
            tick: m.order_constraints().tick_size,
            distance: sign * (m.spot - m.strike) / m.strike * 10_000.,
            curve: Curve::new(cfg, fair),
        }
    }
    fn valid(&self) -> bool {
        (0.0..=1.).contains(&self.fair)
            && self.distance.is_finite()
            && (0.0..1.).contains(&self.bid)
            && (0.0..1.).contains(&self.ask)
            && (self.bid > 0. || self.ask > 0.)
            && (self.ask == 0. || self.bid < self.ask)
            && self.tick > 0.
            && self.tick <= 0.01
    }
    fn confirmed(&self, cfg: &TailV3Config) -> bool {
        self.valid()
            && self.fair >= cfg.probability_threshold
            && self.distance >= cfg.min_distance_bps
    }
    fn external_bid(&self, o: &MakerOrder) -> f64 {
        if o.acknowledged
            && (self.bid - o.price).abs() <= EPS
            && let Some(d) = self.depth
            && d.quantity <= o.remaining() + EPS
        {
            return d.next_price.unwrap_or_default();
        }
        self.bid
    }
    fn in_front(&self, o: &MakerOrder) -> bool {
        let bid = self.external_bid(o);
        bid > 0.
            && o.price + EPS >= bid
            && o.price <= bid + self.tick + EPS
            && (self.ask == 0. || o.price + EPS < self.ask)
    }
}

pub struct TailV3Strategy {
    config: TailV3Config,
    state: TailV3State,
    withdrawal: Vec<MakerWithdrawal>,
    rejected: [Rejections; 2],
    input_limits: (i64, i64),
    pub entry_confirmed: bool,
    pub last_no_trade_reason: Option<&'static str>,
}

impl TailV3Strategy {
    pub fn new(config: TailV3Config) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            state: Default::default(),
            withdrawal: vec![],
            rejected: Default::default(),
            input_limits: (BOOK_TTL, SPOT_TTL),
            entry_confirmed: false,
            last_no_trade_reason: None,
        })
    }

    pub fn set_input_limits(&mut self, book_age_ns: i64, spot_age_ns: i64) {
        self.input_limits = (book_age_ns.min(BOOK_TTL), spot_age_ns.min(SPOT_TTL));
    }
    pub fn snapshot_limits_ns(&self) -> (i64, i64) {
        self.input_limits
    }
    pub fn deadline(&self, m: &MarketSnapshot, priced_ns: i64) -> i64 {
        m.expiry_ns
            .min(priced_ns.saturating_add(BOOK_TTL))
            .min(age_deadline(
                m.timestamp_ns,
                m.book_age_ns,
                self.input_limits.0,
            ))
            .min(age_deadline(
                m.timestamp_ns,
                m.spot_age_ns,
                self.input_limits.1,
            ))
    }
    pub fn direction(&self, id: &str) -> Option<(Outcome, Phase)> {
        self.state
            .tail_v3_markets
            .get(id)
            .map(|m| (m.original, m.phase))
    }
    pub fn restore_direction(&mut self, id: &str, original: Outcome, phase: Phase) -> Result<()> {
        let m = self
            .state
            .tail_v3_markets
            .entry(id.into())
            .or_insert_with(|| Market::new(original, phase));
        check(
            m.original == original && m.phase == phase,
            "outcome",
            "恢复的尾盘方向或阶段冲突",
        )?;
        Ok(())
    }
    pub fn has_resting_maker(&self, id: &str) -> bool {
        self.state
            .tail_v3_markets
            .get(id)
            .and_then(|m| m.maker.as_ref())
            .is_some_and(|o| !o.retiring)
    }
    pub fn retiring_orders(&self) -> impl Iterator<Item = &MakerOrder> {
        self.state
            .tail_v3_markets
            .values()
            .filter_map(|m| m.maker.as_ref())
            .filter(|o| o.retiring)
    }
    pub fn take_withdrawal(&mut self) -> Option<MakerWithdrawal> {
        self.withdrawal.pop()
    }
    pub fn retire_all(&mut self) {
        self.entry_confirmed = false;
        for m in self.state.tail_v3_markets.values_mut() {
            m.cancel(&mut self.withdrawal, "withdraw", None);
        }
    }
    pub fn suppress_rejected_quote(&mut self, intent: &TradeIntent, until_book_moves: bool) {
        self.rejected[usize::from(!intent.post_only)].suppress(
            intent,
            until_book_moves,
            until_book_moves,
        );
    }
    pub fn recheck_limits(&mut self, e: &ExecutionSnapshot) {
        if let Some(m) = self.state.tail_v3_markets.get_mut(&e.market_id) {
            m.check_quantity(&self.config, e, &mut self.withdrawal);
        }
    }

    pub fn register_order(&mut self, id: &str, intent: &TradeIntent) -> Result<()> {
        self.track_order(id, intent, false)
    }
    pub(crate) fn track_order(
        &mut self,
        id: &str,
        intent: &TradeIntent,
        replay: bool,
    ) -> Result<()> {
        intent.validate()?;
        let price = intent.limit_price.unwrap_or_default();
        check(
            !id.is_empty()
                && intent.reason == TAIL_V3
                && intent.side == OrderSide::Buy
                && intent.quantity_unit == QuantityUnit::Base
                && price > 0.
                && price <= 0.99 + EPS
                && price * intent.quantity >= 1. - EPS,
            "tail_v3_intent",
            "只接受本策略生成的限价买单",
        )?;
        let market = self
            .state
            .tail_v3_markets
            .entry(intent.market_id.clone())
            .or_insert_with(|| Market::new(intent.outcome, Phase::Opening));
        if market.side() != intent.outcome
            || (!replay && market.phase == Phase::Draining)
            || market.ioc.contains_key(id)
            || market
                .maker
                .as_ref()
                .is_some_and(|o| o.client_order_id == id)
        {
            return Err(StrategyError::ConflictingOrder);
        }
        let cfg = &self.config;
        match (intent.order_kind, intent.time_in_force, intent.post_only) {
            (OrderKind::Limit, TimeInForce::Gtc, true) => {
                if market.maker.is_some()
                    || (!replay
                        && (cfg.execution_mode == ExecutionMode::Taker
                            || (market.phase == Phase::Hedging
                                && cfg.execution_mode != ExecutionMode::Maker)))
                {
                    return Err(StrategyError::ConflictingOrder);
                }
                let o = MakerOrder::new(id, intent)?;
                let curve = Curve::new(cfg, intent.fair.unwrap_or_default());
                let target = cfg.target(curve.tier(price).unwrap_or(0));
                check(
                    replay || o.quantity <= target + EPS,
                    "maker",
                    "挂单数量超过目标",
                )?;
                market.maker_target = target;
                market.maker = Some(o);
            }
            (OrderKind::Market, TimeInForce::Ioc, false) => {
                check(
                    market.ioc.len() < MAX_IOC
                        && (replay
                            || (cfg.execution_mode != ExecutionMode::Maker
                                && intent.quantity <= 5. + EPS)),
                    "ioc",
                    "吃单笔数、数量或模式无效",
                )?;
                market.ioc.insert(
                    id.into(),
                    Ioc {
                        price,
                        quantity: intent.quantity,
                        filled: 0.,
                    },
                );
            }
            _ => return Err(StrategyError::ConflictingOrder),
        }
        Ok(())
    }

    pub fn apply_order_update(&mut self, u: &OrderUpdate) -> Result<bool> {
        let Some(m) = self.state.tail_v3_markets.get_mut(&u.market_id) else {
            return Ok(false);
        };
        if let Some(o) = m.ioc.get_mut(&u.client_order_id) {
            if u.filled_quantity > o.quantity + EPS
                || !u.filled_quantity.is_finite()
                || u.filled_quantity < 0.
            {
                return Err(StrategyError::ConflictingOrder);
            }
            let previous = o.filled;
            if let Some(correction) = &u.fill_correction {
                u.validate()?;
                if (previous - correction.expected_filled_quantity).abs() > EPS
                    && (previous - u.filled_quantity).abs() > EPS
                {
                    return Err(StrategyError::ConflictingOrder);
                }
            } else if u.filled_quantity + EPS < previous {
                return Ok(false);
            }
            o.filled = u.filled_quantity;
            if matches!(
                u.status,
                OrderEventStatus::Submitted
                    | OrderEventStatus::Accepted
                    | OrderEventStatus::PartiallyFilled
            ) {
                return Ok((previous - o.filled).abs() > EPS);
            }
            m.ioc.remove(&u.client_order_id);
            return Ok(u.reason == "noMarketMatch"
                || !matches!(
                    u.status,
                    OrderEventStatus::Rejected | OrderEventStatus::Denied
                ));
        }
        let Some(o) = m
            .maker
            .as_mut()
            .filter(|o| o.client_order_id == u.client_order_id)
        else {
            return Ok(false);
        };
        if u.filled_quantity > o.quantity + EPS
            || !u.filled_quantity.is_finite()
            || u.filled_quantity < 0.
        {
            return Err(StrategyError::ConflictingOrder);
        }
        match o.apply(u)? {
            OrderChange::Keep(changed) => Ok(changed),
            OrderChange::Remove(changed) => {
                let (price, quantity) = (o.price, o.quantity);
                if matches!(
                    u.status,
                    OrderEventStatus::Canceled | OrderEventStatus::Expired
                ) {
                    m.last_cancel = Some((m.side(), price, quantity, u.ts_init_ns));
                }
                m.maker = None;
                Ok(changed)
            }
        }
    }
}

impl TailV3Strategy {
    fn fresh(&self, ctx: &DecisionContext) -> bool {
        let (m, p, e) = (&ctx.market, &ctx.pricing, &ctx.execution);
        let now = e.timestamp_ns.max(m.timestamp_ns);
        let limits = m.order_constraints();
        p.timestamp_ns <= now
            && now < self.deadline(m, p.timestamp_ns)
            && m.spot_age_ns >= 0
            && m.book_age_ns >= 0
            && m.spot > 0.
            && m.spot.is_finite()
            && m.strike > 0.
            && m.strike.is_finite()
            && limits.quantity_increment > 0.
            && limits.quantity_increment.is_finite()
            && limits.min_quantity > 0.
            && limits.min_quantity.is_finite()
            && [
                e.free_collateral,
                e.yes_position_qty,
                e.no_position_qty,
                e.pending_yes_qty,
                e.pending_no_qty,
                e.rollback_yes_qty,
                e.rollback_no_qty,
                e.pending_reduce_yes_qty,
                e.pending_reduce_no_qty,
            ]
            .into_iter()
            .all(|v| v.is_finite() && v >= 0.)
    }

    /// 签名期间只复核新单资格，不把已有挂单的概率容忍给尚未派发的委托。
    pub fn can_dispatch(&self, ctx: &DecisionContext, id: &str) -> bool {
        let Some(m) = self.state.tail_v3_markets.get(&ctx.market.market_id) else {
            return false;
        };
        let q = Quote::new(ctx, m.side(), &self.config);
        if !self.entry_confirmed || !self.fresh(ctx) || !q.confirmed(&self.config) {
            return false;
        }
        let inv = m.inventory(&ctx.execution);
        let (price, needed) = if let Some(o) = m.maker.as_ref().filter(|o| o.client_order_id == id)
        {
            if o.retiring || !q.in_front(o) {
                return false;
            }
            (o.price, o.remaining())
        } else if let Some(o) = m.ioc.get(id) {
            if q.ask <= 0. || q.ask > o.price + EPS {
                return false;
            }
            let total = m
                .ioc
                .values()
                .filter(|x| x.price + EPS >= o.price)
                .map(Ioc::remaining)
                .sum();
            (o.price, total)
        } else {
            return false;
        };
        needed <= inv.room + EPS
            && q.curve
                .tier(price)
                .is_some_and(|j| inv.held + needed <= self.config.target(j) + EPS)
    }

    pub fn recheck(&mut self, ctx: &DecisionContext, rest_only: bool) -> Result<()> {
        if rest_only {
            self.entry_confirmed = false;
        }
        self.evaluate(ctx, false).map(|_| ())
    }

    fn evaluate(&mut self, ctx: &DecisionContext, allow_entry: bool) -> Result<Vec<TradeIntent>> {
        let (book, p, e) = (&ctx.market, &ctx.pricing, &ctx.execution);
        check(
            e.market_id == book.market_id && p.market_id == book.market_id,
            "market_id",
            "快照须属于同一市场",
        )?;
        for lane in &mut self.rejected {
            lane.refresh(book);
        }
        let was_confirmed = self.entry_confirmed;
        self.entry_confirmed = false;
        self.last_no_trade_reason = None;
        let cfg = &self.config;
        let preferred = if p.up_probability >= p.down_probability {
            Outcome::Yes
        } else {
            Outcome::No
        };
        let q = Quote::new(ctx, preferred, cfg);
        if !self.fresh(ctx) || !q.valid() || !e.opening_allowed || e.pending_close {
            if let Some(m) = self.state.tail_v3_markets.get_mut(&book.market_id) {
                m.cancel(&mut self.withdrawal, "invalid_input", None);
            }
            self.last_no_trade_reason = Some("tail_input_unavailable");
            return Ok(vec![]);
        }
        let entry = q.confirmed(cfg);
        let positions =
            e.yes_position_qty + e.no_position_qty + e.rollback_yes_qty + e.rollback_no_qty;
        let empty = positions <= EPS && e.pending_yes_qty + e.pending_no_qty <= EPS;
        let state = &mut self.state.tail_v3_markets;
        if !state.contains_key(&book.market_id) {
            if !allow_entry || (!entry && empty) {
                self.last_no_trade_reason = Some("tail_unconfirmed");
                return Ok(vec![]);
            }
            let original = if positions <= EPS {
                preferred
            } else if e.yes_position_qty + e.rollback_yes_qty
                >= e.no_position_qty + e.rollback_no_qty
            {
                Outcome::Yes
            } else {
                Outcome::No
            };
            let phase = if e.yes_position_qty > EPS && e.no_position_qty > EPS {
                Phase::Hedging
            } else {
                Phase::Opening
            };
            state.insert(book.market_id.clone(), Market::new(original, phase));
        }
        let m = state.get_mut(&book.market_id).unwrap();
        if empty && !m.busy() && m.phase != Phase::Hedging && allow_entry {
            m.phase = Phase::Opening;
            if entry {
                m.original = preferred;
            }
        }
        // 仅当反方向存在本模式可用的报价时才锁入对冲流程。
        if allow_entry
            && m.phase == Phase::Opening
            && entry
            && preferred != m.original
            && q.curve
                .tier(if cfg.execution_mode == ExecutionMode::Maker {
                    q.bid
                } else {
                    q.ask
                })
                .is_some()
        {
            m.phase = Phase::Draining;
        }
        if m.phase == Phase::Draining {
            m.cancel(&mut self.withdrawal, "reverse_signal", None);
            if !allow_entry || m.busy() || e.pending_yes_qty + e.pending_no_qty > EPS {
                self.last_no_trade_reason = Some("tail_draining");
                return Ok(vec![]);
            }
            m.phase = Phase::Hedging;
        }
        if let Some(o) = &m.maker
            && !o.retiring
        {
            let held = Quote::new(ctx, m.side(), cfg);
            let reason = if !held.valid() || held.distance < cfg.min_distance_bps {
                Some("tail_distance")
            } else if held.fair + EPS < cfg.cancel_probability(o.price) {
                Some("fair_below_threshold")
            } else if !held.in_front(o) {
                Some("book_moved")
            } else {
                None
            };
            if let Some(reason) = reason {
                m.cancel(&mut self.withdrawal, reason, Some(held.fair));
            } else {
                // 容忍区间内的负额外 edge 只支持保留基础仓位。
                m.maker_target = cfg.target(held.curve.tier(o.price).unwrap_or(0));
                m.check_quantity(cfg, e, &mut self.withdrawal);
            }
        }
        let inv = m.inventory(e);
        let reason = if q.fair < cfg.probability_threshold {
            Some("tail_probability")
        } else if q.distance < cfg.min_distance_bps {
            Some("tail_distance")
        } else if q.side != m.side() || inv.room <= EPS {
            Some("tail_direction_or_position")
        } else {
            None
        };
        self.entry_confirmed = reason.is_none() && (allow_entry || was_confirmed);
        if !allow_entry || reason.is_some() {
            self.last_no_trade_reason = reason.or(Some("tail_resting_recheck"));
            return Ok(vec![]);
        }

        let mut orders = Vec::new();
        let limits = book.order_constraints();
        let mut funds = e.free_collateral;
        let mut plan = |price: f64, quantity: f64, taker: bool| {
            let available = quantity.min(funds / price);
            if available <= 0. {
                return 0.;
            }
            let step = limits
                .quantity_increment
                .max(0.01)
                .max(10_f64.powf(available.log10().floor() - 4.));
            // 多笔部分成交相减后，消除整档边界上的浮点残差。
            let n = (floor_quantity(available + 1e-10, step) * 100.).round() / 100.;
            if n < limits.min_quantity
                || n * price < 1. - EPS
                || self.rejected[usize::from(taker)].contains(&book.market_id, q.side, price, n)
            {
                return 0.;
            }
            let mut intent = buy_quote(ctx, q.side, price, n, cfg.probability_threshold, TAIL_V3);
            intent.bid = (q.bid > 0.).then_some(q.bid);
            intent.ask = (q.ask > 0.).then_some(q.ask);
            if taker {
                intent.post_only = false;
                intent.order_kind = OrderKind::Market;
                intent.time_in_force = TimeInForce::Ioc;
            }
            funds -= n * price;
            orders.push(intent);
            n
        };
        // IOC 只减本路剩余份数。两个半档合单时保留较低的分档限价。
        if cfg.execution_mode != ExecutionMode::Maker
            && let Some(last) = q.curve.tier(q.ask)
        {
            let mut reserved = m.reserved();
            let mut slots = MAX_IOC - m.ioc.len();
            for step in (0..=last + 1).step_by(2) {
                if slots == 0 {
                    break;
                }
                let tier = step.min(last);
                let room = (cfg.target(tier) - inv.held).min(inv.room) - reserved;
                if room <= 0. {
                    continue;
                }
                let n = plan(q.curve.limit(tier), room.min(5.), true);
                if n > 0. {
                    slots -= 1;
                    reserved += n;
                }
            }
        }
        // 单 Maker 必须等旧单终态。旧快照同价且不能确认仍有外部买量时，等待新盘口。
        if cfg.execution_mode != ExecutionMode::Taker
            && m.maker.is_none()
            && q.bid > 0.
            && (m.phase == Phase::Opening || cfg.execution_mode == ExecutionMode::Maker)
            && !m.last_cancel.is_some_and(|(s, px, qty, t)| {
                s == q.side
                    && (px - q.bid).abs() <= EPS
                    && book.book_timestamp_ns <= t
                    && q.depth.is_none_or(|d| d.quantity <= qty + EPS)
            })
        {
            for price in [q.bid + q.tick, q.bid] {
                let price = (price * 10000.).round() / 10000.;
                if q.ask > 0. && price + EPS >= q.ask {
                    continue;
                }
                let Some(tier) = q.curve.tier(price) else {
                    continue;
                };
                let room = (cfg.target(tier) - inv.held).min(inv.room);
                if plan(price, room, false) > 0. {
                    break;
                }
            }
        }
        if orders.is_empty() {
            self.last_no_trade_reason = Some("tail_no_room_or_quote_unchanged");
        }
        Ok(orders)
    }
}

impl Strategy for TailV3Strategy {
    type Error = StrategyError;
    fn decide(&mut self, ctx: &DecisionContext) -> Result<Vec<TradeIntent>> {
        self.evaluate(ctx, true)
    }
}
impl ManagedStrategy for TailV3Strategy {
    type State = TailV3State;
    fn on_order_update(&mut self, u: &OrderUpdate) -> Result<()> {
        self.apply_order_update(u).map(|_| ())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entry_threshold_does_not_move_the_curve() {
        for threshold in [0.90, 0.995] {
            let c = TailV3Config {
                probability_threshold: threshold,
                ..Default::default()
            };
            for (p, cap, d) in [
                (0.90, 0.80, 5.),
                (0.99, 0.98, 3.),
                (0.995, 0.99, 1.),
                (1., 0.99, 1.),
            ] {
                let curve = Curve::new(&c, p);
                assert_eq!(curve.limit(0), cap);
                assert!((curve.divisor - d).abs() < EPS);
                assert_eq!(curve.tier(cap), Some(0));
                assert_eq!(curve.tier(cap + 0.01), None);
            }
            assert_eq!(Curve::new(&c, 0.995).tier(0.95), Some(4));
            assert_eq!(c.target(4), 15.);
            assert!((c.cancel_probability(0.99) - 0.99).abs() < EPS);
            assert!((c.cancel_probability(0.80) - (threshold - 0.005)).abs() < EPS);
        }
    }

    #[test]
    fn entry_and_retention_limits_are_validated() {
        for bad in [0.89, f64::NAN, 1.01] {
            assert!(
                TailV3Config {
                    probability_threshold: bad,
                    ..Default::default()
                }
                .validate()
                .is_err()
            );
        }
        assert!(
            TailV3Config {
                maker_keep_multiplier: 0.9,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            TailV3Config {
                max_multiplier: 2.25,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }
}
