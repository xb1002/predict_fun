//! 两种 Maker 共用订单回报、方向额度和拒单处理，报价规则各自独立。
use pm_contracts::{
    DecisionContext, ExecutionSnapshot, MarketSnapshot, OrderEventStatus, OrderKind, OrderSide,
    OrderUpdate, Outcome, PositionEffect, QuantityUnit, TimeInForce, TradeIntent, Validate,
};
use serde::{Deserialize, Serialize};

use crate::{Result, StrategyError, config::check};

// 布尔量表示是否需要重新报价，拒单另由执行层分类处理。
pub(crate) enum OrderChange {
    Keep(bool),
    Remove(bool),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MakerOrder {
    pub client_order_id: String,
    pub price: f64,
    pub quantity: f64,
    pub filled: f64,
    pub acknowledged: bool,
    pub retiring: bool,
}
impl MakerOrder {
    pub(crate) fn remaining(&self) -> f64 {
        (self.quantity - self.filled).max(0.0)
    }

    pub(crate) fn new(id: &str, intent: &TradeIntent) -> Result<Self> {
        intent.validate()?;
        check(
            !id.is_empty()
                && intent.side == OrderSide::Buy
                && intent.order_kind == OrderKind::Limit
                && intent.quantity_unit == QuantityUnit::Base
                && intent.post_only
                && intent.time_in_force == TimeInForce::Gtc
                && intent.limit_price.is_some_and(|p| p > 0.0 && p < 1.0),
            "maker_intent",
            "仅接受策略生成的post-only买单",
        )?;
        Ok(Self {
            client_order_id: id.into(),
            price: intent.limit_price.unwrap(),
            quantity: intent.quantity,
            filled: 0.0,
            acknowledged: false,
            retiring: false,
        })
    }

    pub(crate) fn apply(&mut self, update: &OrderUpdate) -> Result<OrderChange> {
        let fill_changed = (self.filled - update.filled_quantity).abs() > 1e-10;
        if let Some(correction) = &update.fill_correction {
            update.validate()?;
            if update.filled_quantity > self.quantity + 1e-10 {
                return Err(StrategyError::ConflictingOrder);
            }
            if (self.filled - correction.expected_filled_quantity).abs() <= 1e-10 {
                self.filled = update.filled_quantity;
            } else if fill_changed {
                return Err(StrategyError::ConflictingOrder);
            }
            return Ok(OrderChange::Keep(fill_changed));
        }
        if update.filled_quantity + 1e-10 < self.filled {
            return Ok(OrderChange::Keep(false));
        }
        self.filled = update.filled_quantity;
        match update.status {
            OrderEventStatus::Submitted => {}
            OrderEventStatus::Accepted | OrderEventStatus::PartiallyFilled => {
                self.acknowledged = true
            }
            OrderEventStatus::Rejected | OrderEventStatus::Denied => {
                return Ok(OrderChange::Remove(false));
            }
            _ => return Ok(OrderChange::Remove(true)),
        }
        Ok(OrderChange::Keep(fill_changed))
    }
}

pub(crate) fn validate_orders<'a, I: Iterator<Item = &'a MakerOrder>>(
    markets: impl Iterator<Item = (&'a String, I)>,
) -> pm_contracts::Result<()> {
    let mut ids = std::collections::BTreeSet::new();
    for (market, orders) in markets {
        check(!market.is_empty(), "market_id", "不能为空")?;
        for order in orders {
            check(
                !order.client_order_id.is_empty() && ids.insert(&order.client_order_id),
                "client_order_id",
                "必须非空且唯一",
            )?;
            check(
                order.price > 0.0
                    && order.price < 1.0
                    && order.quantity.is_finite()
                    && order.quantity > 0.0
                    && order.filled.is_finite()
                    && order.filled >= 0.0
                    && order.filled <= order.quantity,
                "maker_order",
                "价格或数量无效",
            )?;
        }
    }
    Ok(())
}

pub(crate) fn position_exposure(e: &ExecutionSnapshot) -> [f64; 2] {
    let net = e.yes_position_qty - e.no_position_qty;
    [
        net + e.rollback_yes_qty + e.pending_reduce_no_qty,
        -net + e.rollback_no_qty + e.pending_reduce_yes_qty,
    ]
}

#[derive(PartialEq)]
struct RejectedQuote {
    market_id: String,
    outcome: Outcome,
    price: f64,
    quantity: Option<f64>,
    book: Option<(f64, f64)>,
}

#[derive(Default)]
pub(crate) struct Rejections(Vec<RejectedQuote>);

impl Rejections {
    /// 使用被拒订单发出时的盘口，避免迟到的拒单回报拦住新报价。
    pub(crate) fn suppress(
        &mut self,
        intent: &TradeIntent,
        until_book_moves: bool,
        by_price: bool,
    ) {
        let Some(price) = intent.limit_price else {
            return;
        };
        let rejected = RejectedQuote {
            market_id: intent.market_id.clone(),
            outcome: intent.outcome,
            price,
            quantity: (!by_price).then_some(intent.quantity),
            book: if until_book_moves {
                Some((
                    intent.bid.unwrap_or_default(),
                    intent.ask.unwrap_or_default(),
                ))
            } else {
                None
            },
        };
        if !self.0.contains(&rejected) {
            self.0.push(rejected);
        }
    }

    pub(crate) fn refresh(&mut self, m: &MarketSnapshot) {
        let bid = [m.yes_bid, m.no_bid];
        let ask = [m.yes_ask, m.no_ask];
        self.0.retain(|q| {
            let side = usize::from(q.outcome == Outcome::No);
            q.market_id != m.market_id || q.book.is_none_or(|b| b == (bid[side], ask[side]))
        });
    }

    pub(crate) fn contains(
        &self,
        market: &str,
        outcome: Outcome,
        price: f64,
        quantity: f64,
    ) -> bool {
        self.0.iter().any(|q| {
            q.market_id == market
                && q.outcome == outcome
                && q.price == price
                && q.quantity.is_none_or(|v| v == quantity)
        })
    }
}

pub(crate) fn buy_quote(
    ctx: &DecisionContext,
    outcome: Outcome,
    target: f64,
    quantity: f64,
    threshold: f64,
    reason: &'static str,
) -> TradeIntent {
    let m = &ctx.market;
    let p = &ctx.pricing;
    let (instrument, fair, raw, bid, ask) = match outcome {
        Outcome::Yes => (
            &m.yes_instrument_id,
            p.up_probability,
            p.raw_up_probability,
            m.yes_bid,
            m.yes_ask,
        ),
        Outcome::No => (
            &m.no_instrument_id,
            p.down_probability,
            p.raw_down_probability,
            m.no_bid,
            m.no_ask,
        ),
    };
    TradeIntent {
        market_id: m.market_id.clone(),
        instrument_id: instrument.clone(),
        outcome,
        side: OrderSide::Buy,
        order_kind: OrderKind::Limit,
        time_in_force: TimeInForce::Gtc,
        quantity,
        quantity_unit: QuantityUnit::Base,
        limit_price: Some(target),
        post_only: true,
        position_effect: PositionEffect::OpenOrIncrease,
        valid_until_ns: None,
        reason: reason.into(),
        fair: Some(fair),
        raw_fair: Some(raw),
        bid: Some(bid),
        ask: Some(ask),
        edge: Some(fair - target),
        raw_edge: Some(raw - target),
        threshold: Some(threshold),
    }
}
