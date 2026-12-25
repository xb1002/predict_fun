use pm_contracts::{
    DecisionContext, ManagedStrategy, OrderEventStatus, OrderUpdate, Strategy, TradeIntent,
    Validate,
};
use serde::{Deserialize, Serialize};

use crate::{
    Result, SYMMETRIC_MAKER_V1, SYMMETRIC_MAKER_V2, StrategyError, SymmetricMakerV1Config,
    SymmetricMakerV1State, SymmetricMakerV1Strategy, SymmetricMakerV2Config, SymmetricMakerV2State,
    SymmetricMakerV2Strategy, TAIL_IOC_V1, TAIL_V2, TAIL_V3, TAKER_IOC_V1, TailIocV1Config,
    TailIocV1State, TailIocV1Strategy, TailV2Config, TailV2State, TailV2Strategy, TailV3Config,
    TailV3State, TailV3Strategy, TakerIocV1Config, TakerIocV1State, TakerIocV1Strategy,
    kernel::{MarketDecision, MarketInput, OrderTransition, market_step, order_update_step},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StrategyKind {
    Taker,
    Tail,
    Maker,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StrategySpec {
    pub name: &'static str,
    pub kind: StrategyKind,
    pub has_numeric_kernel: bool,
}

pub fn available_strategies() -> &'static [&'static str] {
    &[
        TAKER_IOC_V1,
        TAIL_IOC_V1,
        TAIL_V2,
        TAIL_V3,
        SYMMETRIC_MAKER_V1,
        SYMMETRIC_MAKER_V2,
    ]
}

pub fn is_maker_name(name: &str) -> bool {
    matches!(name, SYMMETRIC_MAKER_V1 | SYMMETRIC_MAKER_V2)
}

pub fn is_managed_tail(name: &str) -> bool {
    matches!(name, TAIL_V2 | TAIL_V3)
}

pub fn records_dispatch(name: &str) -> bool {
    is_maker_name(name) || is_managed_tail(name)
}

pub fn get_strategy_spec(name: &str) -> Result<StrategySpec> {
    match name.trim().to_ascii_lowercase().as_str() {
        TAKER_IOC_V1 => Ok(StrategySpec {
            name: TAKER_IOC_V1,
            kind: StrategyKind::Taker,
            has_numeric_kernel: true,
        }),
        TAIL_IOC_V1 => Ok(StrategySpec {
            name: TAIL_IOC_V1,
            kind: StrategyKind::Tail,
            has_numeric_kernel: false,
        }),
        TAIL_V2 => Ok(StrategySpec {
            name: TAIL_V2,
            kind: StrategyKind::Tail,
            has_numeric_kernel: false,
        }),
        TAIL_V3 => Ok(StrategySpec {
            name: TAIL_V3,
            kind: StrategyKind::Tail,
            has_numeric_kernel: false,
        }),
        SYMMETRIC_MAKER_V1 => Ok(StrategySpec {
            name: SYMMETRIC_MAKER_V1,
            kind: StrategyKind::Maker,
            has_numeric_kernel: false,
        }),
        SYMMETRIC_MAKER_V2 => Ok(StrategySpec {
            name: SYMMETRIC_MAKER_V2,
            kind: StrategyKind::Maker,
            has_numeric_kernel: false,
        }),
        _ => Err(StrategyError::UnknownStrategy(name.into())),
    }
}

type OrderUpdateKernel = fn(
    Option<u64>,
    Option<u64>,
    u64,
    OrderEventStatus,
    i64,
    i64,
    i64,
) -> Result<OrderTransition<u64>>;

pub struct NumericStrategyKernel {
    pub market_step: fn(&MarketInput, &TakerIocV1Config) -> Result<Option<MarketDecision>>,
    pub order_update_step: OrderUpdateKernel,
}

pub fn get_numeric_kernel(name: &str) -> Result<NumericStrategyKernel> {
    if !get_strategy_spec(name)?.has_numeric_kernel {
        return Err(StrategyError::NoNumericKernel);
    }
    Ok(NumericStrategyKernel {
        market_step,
        order_update_step: order_update_step::<u64>,
    })
}

#[derive(Clone, Debug)]
pub enum StrategyConfig {
    Taker(TakerIocV1Config),
    Tail(TailIocV1Config),
    TailV2(TailV2Config),
    TailV3(TailV3Config),
    Maker(SymmetricMakerV1Config),
    MakerV2(SymmetricMakerV2Config),
}

/// JSON 保持各策略旧状态的原始形状，不增加 Rust 枚举标签。
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(untagged)]
pub enum StrategyState {
    Taker(TakerIocV1State),
    Tail(TailIocV1State),
    TailV2(TailV2State),
    TailV3(TailV3State),
    Maker(SymmetricMakerV1State),
    MakerV2(SymmetricMakerV2State),
}

impl Validate for StrategyState {
    fn validate(&self) -> pm_contracts::Result<()> {
        match self {
            Self::Taker(state) => state.validate(),
            Self::Tail(state) => state.validate(),
            Self::TailV2(state) => state.validate(),
            Self::TailV3(state) => state.validate(),
            Self::Maker(state) => state.validate(),
            Self::MakerV2(state) => state.validate(),
        }
    }
}

pub enum SelectedStrategy {
    Taker(TakerIocV1Strategy),
    Tail(TailIocV1Strategy),
    TailV2(TailV2Strategy),
    TailV3(TailV3Strategy),
    Maker(SymmetricMakerV1Strategy),
    MakerV2(SymmetricMakerV2Strategy),
}
impl SelectedStrategy {
    pub fn is_maker(&self) -> bool {
        matches!(self, Self::Maker(_) | Self::MakerV2(_))
    }
    pub fn is_managed_tail(&self) -> bool {
        matches!(self, Self::TailV2(_) | Self::TailV3(_))
    }
    pub fn manages_orders(&self) -> bool {
        self.is_maker() || self.is_managed_tail()
    }
    pub fn recheck_limits(&mut self, account: &pm_contracts::ExecutionSnapshot) {
        match self {
            Self::Maker(s) => {
                s.recheck_limits(account);
            }
            Self::TailV2(s) => s.recheck_limits(account),
            Self::TailV3(s) => s.recheck_limits(account),
            Self::MakerV2(s) => {
                s.recheck_limits(account);
            }
            _ => {}
        }
    }
    pub fn retiring_orders(&self) -> impl Iterator<Item = &crate::maker::MakerOrder> {
        let (single, ladder, tail) = match self {
            Self::Maker(s) => (Some(s), None, None),
            Self::MakerV2(s) => (None, Some(s), None),
            Self::TailV2(s) => (None, None, Some(s)),
            _ => (None, None, None),
        };
        let v3 = match self {
            Self::TailV3(s) => Some(s),
            _ => None,
        };
        single
            .into_iter()
            .flat_map(SymmetricMakerV1Strategy::retiring_orders)
            .chain(
                ladder
                    .into_iter()
                    .flat_map(SymmetricMakerV2Strategy::retiring_orders),
            )
            .chain(tail.into_iter().flat_map(TailV2Strategy::retiring_orders))
            .chain(v3.into_iter().flat_map(TailV3Strategy::retiring_orders))
    }
    pub fn suppress_rejected_quote(&mut self, intent: &TradeIntent, until_book_moves: bool) {
        match self {
            Self::Maker(s) => s.suppress_rejected_quote(intent, until_book_moves),
            Self::MakerV2(s) => s.suppress_rejected_quote(intent, until_book_moves),
            Self::TailV2(s) => s.suppress_rejected_quote(intent, until_book_moves),
            Self::TailV3(s) => s.suppress_rejected_quote(intent, until_book_moves),
            _ => {}
        }
    }
    pub fn apply_order_update(&mut self, update: &OrderUpdate) -> Result<bool> {
        match self {
            Self::Maker(s) => s.apply_order_update(update),
            Self::MakerV2(s) => s.apply_order_update(update),
            Self::TailV2(s) => s.apply_order_update(update),
            Self::TailV3(s) => s.apply_order_update(update),
            _ => self.on_order_update(update).map(|_| false),
        }
    }
    pub fn register_order(&mut self, id: &str, intent: &TradeIntent) -> Result<()> {
        match self {
            Self::Maker(s) => s.register_order(id, intent),
            Self::MakerV2(s) => s.register_order(id, intent),
            Self::TailV2(s) => s.register_order(id, intent),
            Self::TailV3(s) => s.register_order(id, intent),
            _ => Ok(()),
        }
    }
    pub fn replay_order(&mut self, intent: &TradeIntent, update: &OrderUpdate) -> Result<()> {
        if self.manages_orders() {
            update.validate()?;
            if update.market_id != intent.market_id
                || update.instrument_id != intent.instrument_id
                || update.filled_quantity > intent.quantity
            {
                return Err(StrategyError::ConflictingOrder);
            }
            match self {
                Self::Maker(s) => s.track_order(&update.client_order_id, intent)?,
                Self::MakerV2(s) => s.track_order(&update.client_order_id, intent)?,
                Self::TailV2(s) => s.track_order(&update.client_order_id, intent, true)?,
                Self::TailV3(s) => s.track_order(&update.client_order_id, intent, true)?,
                _ => unreachable!(),
            }
        }
        self.on_order_update(update)
    }
    pub fn cancel_orders(&self) -> Vec<String> {
        match self {
            Self::Maker(s) => s.cancel_orders(),
            Self::MakerV2(s) => s.cancel_orders(),
            Self::TailV2(_) | Self::TailV3(_) => self
                .retiring_orders()
                .filter(|o| o.acknowledged)
                .map(|o| o.client_order_id.clone())
                .collect(),
            _ => vec![],
        }
    }
    pub fn retire_quotes(&mut self) {
        match self {
            Self::Maker(s) => s.retire_all(),
            Self::MakerV2(s) => s.retire_all(),
            Self::TailV2(s) => s.retire_all(),
            Self::TailV3(s) => s.retire_all(),
            _ => {}
        }
    }

    pub fn no_trade_reason(&self) -> Option<&'static str> {
        match self {
            Self::Taker(s) => s.last_no_trade_reason,
            Self::Tail(s) => s.last_no_trade_reason,
            Self::TailV2(s) => s.last_no_trade_reason,
            Self::TailV3(s) => s.last_no_trade_reason,
            Self::Maker(s) => s.last_no_trade_reason,
            Self::MakerV2(s) => s.last_no_trade_reason,
        }
    }
}

/// 启动时静态选择具体实现；热循环无需查询注册表。
pub fn create_strategy(name: &str, config: Option<StrategyConfig>) -> Result<SelectedStrategy> {
    match (get_strategy_spec(name)?.name, config) {
        (TAKER_IOC_V1, None) => Ok(SelectedStrategy::Taker(TakerIocV1Strategy::new(
            TakerIocV1Config::default(),
        )?)),
        (TAKER_IOC_V1, Some(StrategyConfig::Taker(config))) => {
            Ok(SelectedStrategy::Taker(TakerIocV1Strategy::new(config)?))
        }
        (TAIL_IOC_V1, None) => Ok(SelectedStrategy::Tail(TailIocV1Strategy::new(
            TailIocV1Config::default(),
        )?)),
        (TAIL_IOC_V1, Some(StrategyConfig::Tail(config))) => {
            Ok(SelectedStrategy::Tail(TailIocV1Strategy::new(config)?))
        }
        (TAIL_V2, None) => Ok(SelectedStrategy::TailV2(TailV2Strategy::new(
            TailV2Config::default(),
        )?)),
        (TAIL_V2, Some(StrategyConfig::TailV2(config))) => {
            Ok(SelectedStrategy::TailV2(TailV2Strategy::new(config)?))
        }
        (TAIL_V3, None) => Ok(SelectedStrategy::TailV3(TailV3Strategy::new(
            TailV3Config::default(),
        )?)),
        (TAIL_V3, Some(StrategyConfig::TailV3(config))) => {
            Ok(SelectedStrategy::TailV3(TailV3Strategy::new(config)?))
        }
        (SYMMETRIC_MAKER_V1, None) => Ok(SelectedStrategy::Maker(SymmetricMakerV1Strategy::new(
            SymmetricMakerV1Config::default(),
        )?)),
        (SYMMETRIC_MAKER_V1, Some(StrategyConfig::Maker(config))) => Ok(SelectedStrategy::Maker(
            SymmetricMakerV1Strategy::new(config)?,
        )),
        (SYMMETRIC_MAKER_V2, None) => Ok(SelectedStrategy::MakerV2(SymmetricMakerV2Strategy::new(
            SymmetricMakerV2Config::default(),
        )?)),
        (SYMMETRIC_MAKER_V2, Some(StrategyConfig::MakerV2(config))) => Ok(
            SelectedStrategy::MakerV2(SymmetricMakerV2Strategy::new(config)?),
        ),
        _ => Err(StrategyError::ConfigMismatch),
    }
}

impl Strategy for SelectedStrategy {
    type Error = StrategyError;
    fn decide(&mut self, context: &DecisionContext) -> Result<Vec<TradeIntent>> {
        match self {
            Self::Taker(strategy) => strategy.decide(context),
            Self::Tail(strategy) => strategy.decide(context),
            Self::TailV2(strategy) => strategy.decide(context),
            Self::TailV3(strategy) => strategy.decide(context),
            Self::Maker(strategy) => strategy.decide(context),
            Self::MakerV2(strategy) => strategy.decide(context),
        }
    }
}

impl ManagedStrategy for SelectedStrategy {
    type State = StrategyState;
    fn on_order_update(&mut self, update: &OrderUpdate) -> Result<()> {
        match self {
            Self::Taker(strategy) => strategy.on_order_update(update),
            Self::Tail(strategy) => strategy.on_order_update(update),
            Self::TailV2(strategy) => strategy.on_order_update(update),
            Self::TailV3(strategy) => strategy.on_order_update(update),
            Self::Maker(strategy) => strategy.on_order_update(update),
            Self::MakerV2(strategy) => strategy.on_order_update(update),
        }
    }
    fn snapshot_state(&self) -> Self::State {
        match self {
            Self::Taker(strategy) => StrategyState::Taker(strategy.snapshot_state()),
            Self::Tail(strategy) => StrategyState::Tail(strategy.snapshot_state()),
            Self::TailV2(strategy) => StrategyState::TailV2(strategy.snapshot_state()),
            Self::TailV3(strategy) => StrategyState::TailV3(strategy.snapshot_state()),
            Self::Maker(strategy) => StrategyState::Maker(strategy.snapshot_state()),
            Self::MakerV2(strategy) => StrategyState::MakerV2(strategy.snapshot_state()),
        }
    }
    fn restore_state(&mut self, state: Self::State) -> Result<()> {
        match (self, state) {
            (Self::Taker(strategy), StrategyState::Taker(state)) => strategy.restore_state(state),
            (Self::Tail(strategy), StrategyState::Tail(state)) => strategy.restore_state(state),
            (Self::TailV2(strategy), StrategyState::TailV2(state)) => strategy.restore_state(state),
            (Self::TailV3(strategy), StrategyState::TailV3(state)) => strategy.restore_state(state),
            (Self::Maker(strategy), StrategyState::Maker(state)) => strategy.restore_state(state),
            (Self::MakerV2(strategy), StrategyState::MakerV2(state)) => {
                strategy.restore_state(state)
            }
            _ => Err(StrategyError::StateMismatch),
        }
    }
}
