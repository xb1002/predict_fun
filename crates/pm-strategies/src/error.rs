use std::{error::Error, fmt};

use pm_contracts::ContractError;

#[derive(Debug)]
pub enum StrategyError {
    Contract(ContractError),
    MissingTickSize,
    ConflictingOrder,
    CooldownOverflow,
    PriceOverflow,
    UnknownStrategy(String),
    ConfigMismatch,
    StateMismatch,
    NoNumericKernel,
}

impl fmt::Display for StrategyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Contract(error) => error.fmt(formatter),
            Self::MissingTickSize => formatter.write_str("策略需要 MarketSnapshot.tick_size"),
            Self::ConflictingOrder => formatter.write_str("同一市场收到第二个不同的活跃订单"),
            Self::CooldownOverflow => formatter.write_str("冷却截止时间超出 i64 范围"),
            Self::PriceOverflow => formatter.write_str("价格取 tick 计算超出有限浮点数范围"),
            Self::UnknownStrategy(name) => write!(formatter, "未知策略: {name:?}"),
            Self::ConfigMismatch => formatter.write_str("配置类型与所选策略不匹配"),
            Self::StateMismatch => formatter.write_str("状态类型与所选策略不匹配"),
            Self::NoNumericKernel => formatter.write_str("该策略没有独立 taker 数值内核"),
        }
    }
}

impl Error for StrategyError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Contract(error) => Some(error),
            _ => None,
        }
    }
}

impl From<ContractError> for StrategyError {
    fn from(error: ContractError) -> Self {
        Self::Contract(error)
    }
}

pub type Result<T> = std::result::Result<T, StrategyError>;
