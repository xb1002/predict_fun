use pm_contracts::{
    DecisionContext, ManagedStrategy, OrderKind, OrderSide, OrderUpdate, Outcome, PositionEffect,
    QuantityUnit, Strategy, TradeIntent, Validate,
};

use crate::kernel::{MarketInput, market_step_diagnosed, round_price, tick_price};
use crate::state::OrderState;
use crate::{Result, StrategyError, TakerIocV1Config, TakerIocV1State};

pub struct TakerIocV1Strategy {
    pub last_no_trade_reason: Option<&'static str>,
    config: TakerIocV1Config,
    orders: OrderState,
}

impl TakerIocV1Strategy {
    pub fn new(config: TakerIocV1Config) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            last_no_trade_reason: None,
            config,
            orders: OrderState::default(),
        })
    }

    pub fn config(&self) -> &TakerIocV1Config {
        &self.config
    }
}

impl Strategy for TakerIocV1Strategy {
    type Error = StrategyError;

    fn decide(&mut self, context: &DecisionContext) -> Result<Vec<TradeIntent>> {
        let market = &context.market;
        let pricing = &context.pricing;
        let execution = &context.execution;
        let tick_size = market.tick_size.ok_or(StrategyError::MissingTickSize)?;
        let state = self.orders.market(&market.market_id);
        let input = MarketInput {
            fair: pricing.up_probability,
            raw_fair: pricing.raw_up_probability,
            best_bid: market.yes_bid,
            best_ask: market.yes_ask,
            constraints: market.order_constraints(),
            yes_position_qty: execution.yes_position_qty,
            no_position_qty: execution.no_position_qty,
            pending_yes_qty: execution.pending_yes_qty,
            pending_no_qty: execution.pending_no_qty,
            opening_allowed: execution.opening_allowed,
            timestamp_ns: execution.timestamp_ns,
            expiry_ns: market.expiry_ns,
            has_inflight: state.is_some_and(|state| state.has_inflight()),
            cooldown_until_ns: state.map_or(0, |state| state.cooldown_until_ns),
        };
        let (decision, reason) = market_step_diagnosed(&input, &self.config)?;
        self.last_no_trade_reason = reason;
        let Some(decision) = decision else {
            return Ok(Vec::new());
        };
        let (instrument_id, fair, raw_fair, bid, ask, mut limit_price, reason) =
            match decision.outcome {
                Outcome::Yes => (
                    &market.yes_instrument_id,
                    pricing.up_probability,
                    pricing.raw_up_probability,
                    market.yes_bid,
                    market.yes_ask,
                    decision.synthetic_limit,
                    "taker_buy_yes",
                ),
                Outcome::No => (
                    &market.no_instrument_id,
                    pricing.down_probability,
                    pricing.raw_down_probability,
                    round_price(1.0 - market.yes_ask),
                    round_price(1.0 - market.yes_bid),
                    round_price(1.0 - decision.synthetic_limit),
                    "taker_buy_no",
                ),
            };
        if let Some(cap) = self.config.limit_price_cap_above_ask {
            limit_price = tick_price(limit_price.min(ask + cap), tick_size, false)?;
        }
        crate::config::check(
            (0.0..=1.0).contains(&limit_price),
            "limit_price",
            "最终限价必须位于 [0, 1]",
        )?;
        let intent = TradeIntent {
            market_id: market.market_id.clone(),
            instrument_id: instrument_id.clone(),
            outcome: decision.outcome,
            side: OrderSide::Buy,
            order_kind: OrderKind::Limit,
            time_in_force: self.config.time_in_force,
            quantity: decision.quantity,
            quantity_unit: QuantityUnit::Base,
            limit_price: Some(limit_price),
            post_only: false,
            position_effect: PositionEffect::OpenOrIncrease,
            valid_until_ns: None,
            reason: reason.into(),
            fair: Some(fair),
            raw_fair: Some(raw_fair),
            bid: Some(bid),
            ask: Some(ask),
            edge: Some(decision.edge),
            raw_edge: Some(decision.raw_edge),
            threshold: Some(self.config.start_edge),
        };
        Ok(vec![intent])
    }
}

impl ManagedStrategy for TakerIocV1Strategy {
    type State = TakerIocV1State;

    fn on_order_update(&mut self, update: &OrderUpdate) -> Result<()> {
        self.orders.update(
            update,
            self.config.cooldown_ns,
            self.config.inflight_order_mode,
        )
    }

    fn snapshot_state(&self) -> Self::State {
        self.orders.snapshot()
    }

    fn restore_state(&mut self, state: Self::State) -> Result<()> {
        state.validate()?;
        self.orders.replace(state);
        Ok(())
    }
}
