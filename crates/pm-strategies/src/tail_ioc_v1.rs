use pm_contracts::{
    DecisionContext, ManagedStrategy, OrderKind, OrderSide, OrderUpdate, Outcome, PositionEffect,
    QuantityUnit, Strategy, TradeIntent, Validate,
};

use crate::kernel::{floor_quantity, round_price, tick_price};
use crate::state::OrderState;
use crate::{
    LimitPriceCap, Result, STATE_SCHEMA_VERSION, StrategyError, TailIocV1Config, TailIocV1State,
};

pub struct TailIocV1Strategy {
    pub last_no_trade_reason: Option<&'static str>,
    config: TailIocV1Config,
    orders: OrderState,
}

impl TailIocV1Strategy {
    pub fn new(config: TailIocV1Config) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            last_no_trade_reason: None,
            config,
            orders: OrderState::default(),
        })
    }

    pub fn config(&self) -> &TailIocV1Config {
        &self.config
    }
}

impl Strategy for TailIocV1Strategy {
    type Error = StrategyError;

    fn decide(&mut self, context: &DecisionContext) -> Result<Vec<TradeIntent>> {
        self.last_no_trade_reason = None;
        let market = &context.market;
        let pricing = &context.pricing;
        let execution = &context.execution;
        let config = &self.config;
        let tick_size = market.tick_size.ok_or(StrategyError::MissingTickSize)?;
        let state = self.orders.market(&market.market_id);
        if !execution.opening_allowed {
            self.last_no_trade_reason = Some("opening_disabled");
            return Ok(Vec::new());
        }
        if state.is_some_and(|s| s.has_inflight()) {
            self.last_no_trade_reason = Some("pending_order");
            return Ok(Vec::new());
        }
        if state.is_some_and(|s| execution.timestamp_ns < s.cooldown_until_ns) {
            self.last_no_trade_reason = Some("cooldown");
            return Ok(Vec::new());
        }
        let remaining = i128::from(market.expiry_ns) - i128::from(execution.timestamp_ns);
        if remaining <= 0
            || (config.trade_window_ns > 0 && remaining > i128::from(config.trade_window_ns))
        {
            self.last_no_trade_reason = Some("outside_trade_window");
            return Ok(Vec::new());
        }
        let fair = pricing.up_probability;
        let raw_fair = pricing.raw_up_probability;
        let bid = market.yes_bid;
        let ask = market.yes_ask;
        if !(fair.is_finite()
            && (raw_fair.is_finite() || !config.require_raw_fair_confirmation)
            && bid.is_finite()
            && ask.is_finite()
            && bid < ask)
        {
            self.last_no_trade_reason = Some("invalid_market_input");
            return Ok(Vec::new());
        }
        let yes_edge = fair - ask;
        let no_edge = bid - fair;
        let raw_yes_edge = raw_fair - ask;
        let raw_no_edge = bid - raw_fair;
        let yes_confirmed = if config.require_raw_fair_confirmation {
            yes_edge.min(raw_yes_edge)
        } else {
            yes_edge
        };
        let no_confirmed = if config.require_raw_fair_confirmation {
            no_edge.min(raw_no_edge)
        } else {
            no_edge
        };
        let (
            outcome,
            probability,
            edge,
            raw_edge,
            confirmed_edge,
            side_bid,
            side_ask,
            instrument_id,
            raw_probability,
            reason,
        ) = if yes_confirmed >= config.start_edge - 1e-12 {
            (
                Outcome::Yes,
                fair,
                yes_edge,
                raw_yes_edge,
                yes_confirmed,
                bid,
                ask,
                &market.yes_instrument_id,
                raw_fair,
                "tail_taker_buy_yes",
            )
        } else if no_confirmed >= config.start_edge - 1e-12 {
            (
                Outcome::No,
                1.0 - fair,
                no_edge,
                raw_no_edge,
                no_confirmed,
                round_price(1.0 - ask),
                round_price(1.0 - bid),
                &market.no_instrument_id,
                pricing.raw_down_probability,
                "tail_taker_buy_no",
            )
        } else {
            self.last_no_trade_reason = Some("edge_below_threshold");
            return Ok(Vec::new());
        };
        if probability < config.probability_threshold - 1e-12 {
            self.last_no_trade_reason = Some("probability_below_threshold");
            return Ok(Vec::new());
        }
        if ![
            execution.yes_position_qty,
            execution.no_position_qty,
            execution.pending_yes_qty,
            execution.pending_no_qty,
        ]
        .iter()
        .all(|value| value.is_finite())
        {
            self.last_no_trade_reason = Some("invalid_position_input");
            return Ok(Vec::new());
        }

        let edge_fraction = ((confirmed_edge - config.start_edge)
            / (config.max_edge - config.start_edge))
            .clamp(0.0, 1.0);
        let probability_fraction = ((probability - config.probability_threshold)
            / (config.max_probability_threshold - config.probability_threshold))
            .clamp(0.0, 1.0);
        let target_quantity = config.base_quantity
            * (1.0 + edge_fraction * (config.max_edge_multiplier - 1.0))
            * (1.0 + probability_fraction * (config.max_probability_multiplier - 1.0));
        let yes_qty = execution.yes_position_qty.max(0.0) + execution.pending_yes_qty.max(0.0);
        let no_qty = execution.no_position_qty.max(0.0) + execution.pending_no_qty.max(0.0);
        let current_side = if outcome == Outcome::Yes {
            yes_qty
        } else {
            no_qty
        };
        let remaining_target = target_quantity - current_side;
        if remaining_target < config.min_order_quantity - 1e-12 {
            self.last_no_trade_reason = Some("target_quantity_satisfied");
            return Ok(Vec::new());
        }
        let quantity = remaining_target
            .min(config.max_order_quantity)
            .min((config.side_cap - current_side).max(0.0));
        let quantity = if let Some(increment) = market.quantity_increment {
            if !increment.is_finite() || increment <= 0.0 {
                self.last_no_trade_reason = Some("invalid_quantity_increment");
                return Ok(Vec::new());
            }
            floor_quantity(quantity, increment)
        } else {
            quantity
        };
        if quantity < config.min_order_quantity - 1e-12 {
            self.last_no_trade_reason = Some("below_min_order_quantity");
            return Ok(Vec::new());
        }
        let net_before = yes_qty - no_qty;
        let net_after = net_before
            + if outcome == Outcome::Yes {
                quantity
            } else {
                -quantity
            };
        if current_side + quantity > config.side_cap + 1e-9 {
            self.last_no_trade_reason = Some("side_cap");
            return Ok(Vec::new());
        }
        if net_after.abs() > config.net_cap + 1e-9 && net_after.abs() >= net_before.abs() - 1e-9 {
            self.last_no_trade_reason = Some("net_cap");
            return Ok(Vec::new());
        }

        let cap = match config.limit_price_cap {
            LimitPriceCap::Fair => probability,
            LimitPriceCap::Price(cap) => cap,
        };
        let unrounded_limit = (probability - config.start_edge + config.slippage_tolerance)
            .min(cap)
            .min(1.0 - tick_size);
        let limit_price = tick_price(unrounded_limit, tick_size, false)?;
        if !(0.0 < limit_price && limit_price < 1.0) {
            self.last_no_trade_reason = Some("invalid_limit_price");
            return Ok(Vec::new());
        }
        let intent = TradeIntent {
            market_id: market.market_id.clone(),
            instrument_id: instrument_id.clone(),
            outcome,
            side: OrderSide::Buy,
            order_kind: OrderKind::Limit,
            time_in_force: config.time_in_force,
            quantity,
            quantity_unit: QuantityUnit::Base,
            limit_price: Some(limit_price),
            post_only: false,
            position_effect: PositionEffect::OpenOrIncrease,
            valid_until_ns: None,
            reason: reason.into(),
            fair: Some(probability),
            raw_fair: Some(raw_probability),
            bid: Some(side_bid),
            ask: Some(side_ask),
            edge: Some(edge),
            raw_edge: Some(raw_edge),
            threshold: Some(config.start_edge),
        };
        Ok(vec![intent])
    }
}

impl ManagedStrategy for TailIocV1Strategy {
    type State = TailIocV1State;

    fn on_order_update(&mut self, update: &OrderUpdate) -> Result<()> {
        self.orders.update(
            update,
            self.config.cooldown_ns,
            crate::InflightOrderMode::Single,
        )
    }

    fn snapshot_state(&self) -> Self::State {
        TailIocV1State {
            schema_version: STATE_SCHEMA_VERSION,
            execution: self.orders.snapshot(),
        }
    }

    fn restore_state(&mut self, state: Self::State) -> Result<()> {
        state.validate()?;
        self.orders.replace(state.execution);
        Ok(())
    }
}
