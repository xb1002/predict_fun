//! 无引擎副作用的 taker 决策与订单生命周期转移；配置由策略构造边界校验。

use pm_contracts::{ExecutionSnapshot, OrderEventStatus, Outcome};

use crate::{
    InflightOrderMode, LimitPriceCap, NetCapMode, OrderQuantityMode, Result, StrategyError,
    TakerIocV1Config,
};

/// 兼容旧调用方；内核使用输入中的约束，不足时跳过，不自动补量。
pub const MIN_TAKER_ORDER_QUANTITY: f64 = pm_contracts::LEGACY_MIN_ORDER_QUANTITY;

#[derive(Clone, Copy, Debug)]
pub struct MarketInput {
    pub fair: f64,
    pub raw_fair: f64,
    pub best_bid: f64,
    pub best_ask: f64,
    pub constraints: pm_contracts::OrderConstraints,
    pub yes_position_qty: f64,
    pub no_position_qty: f64,
    pub pending_yes_qty: f64,
    pub pending_no_qty: f64,
    pub opening_allowed: bool,
    pub timestamp_ns: i64,
    pub expiry_ns: i64,
    pub has_inflight: bool,
    pub cooldown_until_ns: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MarketDecision {
    pub outcome: Outcome,
    pub synthetic_limit: f64,
    pub edge: f64,
    pub raw_edge: f64,
    pub confirmed_edge: f64,
    pub quantity: f64,
}

/// None 表示不交易；NO 的限价仍处于 synthetic YES 坐标。
pub fn market_step(
    input: &MarketInput,
    config: &TakerIocV1Config,
) -> Result<Option<MarketDecision>> {
    market_step_diagnosed(input, config).map(|(decision, _)| decision)
}

pub fn market_step_diagnosed(
    input: &MarketInput,
    config: &TakerIocV1Config,
) -> Result<(Option<MarketDecision>, Option<&'static str>)> {
    if !(input.constraints.min_quantity.is_finite() && input.constraints.min_quantity > 0.0) {
        return Ok((None, Some("invalid_order_constraints")));
    }
    if !input.opening_allowed {
        return Ok((None, Some("opening_disabled")));
    }
    if input.has_inflight && config.inflight_order_mode == InflightOrderMode::Single {
        return Ok((None, Some("pending_order")));
    }
    if input.timestamp_ns < input.cooldown_until_ns {
        return Ok((None, Some("cooldown")));
    }
    // 保留旧 taker 语义：仅启用 trade window 时检查到期。tail 始终检查到期。
    if config.trade_window_ns > 0 {
        let remaining = i128::from(input.expiry_ns) - i128::from(input.timestamp_ns);
        if remaining <= 0 || remaining > i128::from(config.trade_window_ns) {
            return Ok((None, Some("outside_trade_window")));
        }
    }
    if !(input.fair.is_finite()
        && (input.raw_fair.is_finite() || !config.require_raw_fair_confirmation)
        && input.best_bid.is_finite()
        && input.best_ask.is_finite()
        && input.best_bid < input.best_ask
        && input.constraints.tick_size.is_finite()
        && input.constraints.tick_size > 0.0)
    {
        return Ok((None, Some("invalid_market_input")));
    }
    if ![
        input.yes_position_qty,
        input.no_position_qty,
        input.pending_yes_qty,
        input.pending_no_qty,
    ]
    .iter()
    .all(|value| value.is_finite())
    {
        return Ok((None, Some("invalid_position_input")));
    }

    let yes_edge = input.fair - input.best_ask;
    let no_edge = input.best_bid - input.fair;
    let raw_yes_edge = input.raw_fair - input.best_ask;
    let raw_no_edge = input.best_bid - input.raw_fair;
    let confirmed_yes = if config.require_raw_fair_confirmation {
        yes_edge.min(raw_yes_edge)
    } else {
        yes_edge
    };
    let confirmed_no = if config.require_raw_fair_confirmation {
        no_edge.min(raw_no_edge)
    } else {
        no_edge
    };
    let yes_qualifies = confirmed_yes >= config.start_edge - 1e-12;
    let no_qualifies = confirmed_no >= config.start_edge - 1e-12;
    if !yes_qualifies && !no_qualifies {
        return Ok((None, Some("edge_below_threshold")));
    }

    let mut decision = if yes_qualifies && (!no_qualifies || confirmed_yes >= confirmed_no - 1e-12)
    {
        let target = taker_limit_target(
            input.fair,
            input.constraints.tick_size,
            Outcome::Yes,
            config,
        );
        MarketDecision {
            outcome: Outcome::Yes,
            synthetic_limit: tick_price(target, input.constraints.tick_size, false)?,
            edge: yes_edge,
            raw_edge: raw_yes_edge,
            confirmed_edge: confirmed_yes,
            quantity: config.order_quantity,
        }
    } else {
        let target =
            taker_limit_target(input.fair, input.constraints.tick_size, Outcome::No, config);
        MarketDecision {
            outcome: Outcome::No,
            synthetic_limit: tick_price(target, input.constraints.tick_size, true)?,
            edge: no_edge,
            raw_edge: raw_no_edge,
            confirmed_edge: confirmed_no,
            quantity: config.order_quantity,
        }
    };
    if !(0.0 < decision.synthetic_limit && decision.synthetic_limit < 1.0) {
        return Ok((None, Some("invalid_limit_price")));
    }
    if config.order_quantity_mode == OrderQuantityMode::Fixed
        && decision.quantity < input.constraints.min_quantity
    {
        return Ok((None, Some("below_min_order_quantity")));
    }

    let yes_position = input.yes_position_qty.max(0.0);
    let no_position = input.no_position_qty.max(0.0);
    let pending_yes = input.pending_yes_qty.max(0.0);
    let pending_no = input.pending_no_qty.max(0.0);
    let yes_qty = yes_position + pending_yes;
    let no_qty = no_position + pending_no;
    if let Some(cap) = config.max_inflight_quantity {
        let pending = match decision.outcome {
            Outcome::Yes => pending_yes,
            Outcome::No => pending_no,
        };
        // 两侧在途都可能不成交，不能互相抵扣；已成交量转入仓位后释放在途额度。
        let room = (cap - pending).max(0.0);
        if room < input.constraints.min_quantity {
            return Ok((None, Some("max_inflight_quantity")));
        }
        if config.order_quantity_mode == OrderQuantityMode::Fixed && decision.quantity > room {
            if !(input.constraints.quantity_increment.is_finite()
                && input.constraints.quantity_increment > 0.0)
            {
                return Ok((None, Some("invalid_quantity_increment")));
            }
            decision.quantity = floor_quantity(room, input.constraints.quantity_increment);
            if decision.quantity < input.constraints.min_quantity {
                return Ok((None, Some("below_min_order_quantity")));
            }
        }
    }
    let side_after = if decision.outcome == Outcome::Yes {
        yes_qty
    } else {
        no_qty
    } + decision.quantity;
    let net_before = yes_qty - no_qty;
    let net_after = net_before
        + if decision.outcome == Outcome::Yes {
            decision.quantity
        } else {
            -decision.quantity
        };
    let net_cap = match config.net_cap_mode {
        NetCapMode::Fixed => config.fixed_net_cap,
        NetCapMode::Dynamic => {
            let fraction = ((decision.confirmed_edge - config.start_edge)
                / (config.dynamic_max_edge - config.start_edge))
                .clamp(0.0, 1.0);
            config.dynamic_start_net_cap
                + fraction * (config.dynamic_max_net_cap - config.dynamic_start_net_cap)
        }
    };
    if config.order_quantity_mode == OrderQuantityMode::DynamicNetRoom
        || config.inflight_order_mode == InflightOrderMode::Multiple
    {
        // 对向在途单可能不成交，因此只用已成交净仓和同向未成交量计算本次容量。
        let net_position = yes_position - no_position;
        let (net_room, side_room) = if decision.outcome == Outcome::Yes {
            (
                net_cap - net_position - pending_yes,
                config.side_cap - yes_qty,
            )
        } else {
            (
                net_cap + net_position - pending_no,
                config.side_cap - no_qty,
            )
        };
        // 动态 edge 容量可以回落，但绝对风险包络始终使用配置的硬净仓上限。
        let hard_cap = hard_net_cap(config);
        let lower_endpoint = net_position - pending_no;
        let upper_endpoint = net_position + pending_yes;
        if lower_endpoint.abs() > hard_cap + 1e-9 || upper_endpoint.abs() > hard_cap + 1e-9 {
            return Ok((None, Some("hard_net_cap")));
        }
        if config.order_quantity_mode == OrderQuantityMode::DynamicNetRoom {
            if !(input.constraints.quantity_increment.is_finite()
                && input.constraints.quantity_increment > 0.0)
            {
                return Ok((None, Some("invalid_quantity_increment")));
            }
            let room = net_room
                .min(side_room)
                .min(config.max_order_quantity)
                .min(config.max_inflight_quantity.map_or(f64::INFINITY, |cap| {
                    cap - if decision.outcome == Outcome::Yes {
                        pending_yes
                    } else {
                        pending_no
                    }
                }))
                .max(0.0);
            decision.quantity = floor_quantity(room, input.constraints.quantity_increment);
            if decision.quantity < input.constraints.min_quantity
                || decision.quantity < config.min_order_quantity - 1e-9
            {
                return Ok((None, Some("below_min_order_quantity")));
            }
        } else if decision.quantity > side_room + 1e-9 {
            return Ok((None, Some("side_cap")));
        } else if decision.quantity > net_room + 1e-9 {
            return Ok((None, Some("net_cap")));
        }
        return Ok((Some(decision), None));
    }
    if side_after > config.side_cap + 1e-9 {
        return Ok((None, Some("side_cap")));
    }
    if net_after.abs() > net_cap + 1e-9 && net_after.abs() >= net_before.abs() - 1e-9 {
        return Ok((None, Some("net_cap")));
    }
    Ok((Some(decision), None))
}

/// 向实际执行步长下取整；容差仅修复二进制表示，不跨越真实数量边界。
pub fn floor_quantity(quantity: f64, increment: f64) -> f64 {
    let units = quantity / increment;
    if !units.is_finite() {
        return quantity - quantity % increment;
    }
    let nearest = units.round();
    let tolerance = 8.0 * f64::EPSILON * units.abs().max(1.0);
    let rounded = if (units - nearest).abs() <= tolerance {
        nearest
    } else {
        units.floor()
    };
    rounded * increment
}

pub fn hard_net_cap(config: &TakerIocV1Config) -> f64 {
    match config.net_cap_mode {
        NetCapMode::Fixed => config.fixed_net_cap,
        NetCapMode::Dynamic => config.dynamic_max_net_cap,
    }
}

/// 执行准入在最新权威账本上再次调用；不重新定价或修改策略选择的数量。
pub fn taker_order_risk_reason(
    execution: &ExecutionSnapshot,
    config: &TakerIocV1Config,
    outcome: Outcome,
    quantity: f64,
    confirmed_edge: f64,
) -> Option<&'static str> {
    let yes = execution.yes_position_qty.max(0.0);
    let no = execution.no_position_qty.max(0.0);
    let py = execution.pending_yes_qty.max(0.0);
    let pn = execution.pending_no_qty.max(0.0);
    let net = yes - no;
    if config.max_inflight_quantity.is_some_and(|cap| {
        let pending = if outcome == Outcome::Yes { py } else { pn };
        pending + quantity > cap + 1e-9
    }) {
        return Some("max_inflight_quantity");
    }
    let cap = match config.net_cap_mode {
        NetCapMode::Fixed => config.fixed_net_cap,
        NetCapMode::Dynamic => {
            let fraction = ((confirmed_edge - config.start_edge)
                / (config.dynamic_max_edge - config.start_edge))
                .clamp(0.0, 1.0);
            config.dynamic_start_net_cap
                + fraction * (config.dynamic_max_net_cap - config.dynamic_start_net_cap)
        }
    };
    let (side, net_room) = match outcome {
        Outcome::Yes => (yes + py, cap - net - py),
        Outcome::No => (no + pn, cap + net - pn),
    };
    if side + quantity > config.side_cap + 1e-9 {
        return Some("side_cap");
    }
    if config.order_quantity_mode == OrderQuantityMode::Fixed
        && config.inflight_order_mode == InflightOrderMode::Single
    {
        let before = yes + py - no - pn;
        let after = before
            + if outcome == Outcome::Yes {
                quantity
            } else {
                -quantity
            };
        if after.abs() > cap + 1e-9 && after.abs() >= before.abs() - 1e-9 {
            return Some("net_cap");
        }
    } else {
        if (net - pn).abs() > hard_net_cap(config) + 1e-9
            || (net + py).abs() > hard_net_cap(config) + 1e-9
        {
            return Some("hard_net_cap");
        }
        if quantity > net_room + 1e-9 {
            return Some("net_cap");
        }
    }
    None
}

/// 返回取 tick 前的 synthetic YES 限价，供策略、回测和静态候选评价共用。
pub fn taker_limit_target(
    fair: f64,
    tick_size: f64,
    outcome: Outcome,
    config: &TakerIocV1Config,
) -> f64 {
    let probability = if outcome == Outcome::Yes {
        fair
    } else {
        1.0 - fair
    };
    let cap = match config.limit_price_cap {
        LimitPriceCap::Fair => probability,
        LimitPriceCap::Price(price) => price,
    };
    match outcome {
        Outcome::Yes => (fair - config.start_edge + config.slippage_tolerance)
            .min(cap)
            .min(1.0 - tick_size),
        // 保留 NO 原来的计算顺序和向上取 tick，避免改变旧配置的浮点舍入。
        Outcome::No => (fair + config.start_edge - config.slippage_tolerance)
            .max(1.0 - cap)
            .max(tick_size),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderTransition<K> {
    pub inflight_order: Option<K>,
    pub last_terminal_order: Option<K>,
    pub cooldown_until_ns: i64,
}

/// K 可以是借用的客户端 ID 或数值订单键；None 显式表示没有订单。
pub fn order_update_step<K: Eq>(
    inflight_order: Option<K>,
    last_terminal_order: Option<K>,
    update_order: K,
    status: OrderEventStatus,
    ts_init_ns: i64,
    cooldown_ns: i64,
    cooldown_until_ns: i64,
) -> Result<OrderTransition<K>> {
    use OrderEventStatus::*;
    let mut next = OrderTransition {
        inflight_order,
        last_terminal_order,
        cooldown_until_ns,
    };
    match status {
        Submitted | Accepted | PartiallyFilled => {
            if let Some(inflight) = &next.inflight_order {
                if *inflight != update_order {
                    return Err(StrategyError::ConflictingOrder);
                }
            } else if next.last_terminal_order.as_ref() != Some(&update_order) {
                next.inflight_order = Some(update_order);
            }
        }
        Filled | Canceled | Rejected | Expired | Denied => {
            if next.inflight_order.as_ref() == Some(&update_order) {
                if status != Denied {
                    let until = ts_init_ns
                        .checked_add(cooldown_ns)
                        .ok_or(StrategyError::CooldownOverflow)?;
                    next.cooldown_until_ns = next.cooldown_until_ns.max(until);
                }
                next.inflight_order = None;
                next.last_terminal_order = Some(update_order);
            }
        }
    }
    Ok(next)
}

/// 固定小数舍入保留 Python round(value, 12) 的二进制浮点到十进制语义。
pub(crate) fn round_price(value: f64) -> f64 {
    format!("{value:.12}")
        .parse()
        .expect("固定小数格式可转换为 f64")
}

pub fn tick_price(target: f64, tick_size: f64, round_up: bool) -> Result<f64> {
    let ticks = if round_up {
        (target / tick_size - 1e-12).ceil()
    } else {
        (target / tick_size + 1e-12).floor()
    };
    if !ticks.is_finite() {
        return Err(StrategyError::PriceOverflow);
    }
    Ok(round_price(ticks * tick_size))
}
