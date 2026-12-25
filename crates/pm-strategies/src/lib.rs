//! 引擎无关的交易策略。执行系统负责权威仓位及订单回报。
//!
//! ```
//! use pm_contracts::{ManagedStrategy, from_json, to_json};
//! use pm_strategies::{TakerIocV1Config, TakerIocV1State, TakerIocV1Strategy};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut strategy = TakerIocV1Strategy::new(TakerIocV1Config::default())?;
//! let saved = to_json(&strategy.snapshot_state())?;
//! strategy.restore_state(from_json::<TakerIocV1State>(&saved)?)?;
//! # Ok(())
//! # }
//! ```

pub mod config;
pub mod error;
pub mod kernel;
mod maker;
pub mod registry;
pub mod state;
pub mod symmetric_maker_v1;
pub mod symmetric_maker_v2;
pub mod tail_ioc_v1;
pub mod tail_v2;
pub mod tail_v3;
pub mod taker_ioc_v1;

/// Predict 的 V2 策略从最新有效行情起算的新单定价有效期。
pub const QUOTE_TTL_NS: i64 = 100_000_000;

pub use config::{
    BASE_QUANTITY, InflightOrderMode, LimitPriceCap, NetCapMode, OrderQuantityMode, TAIL_IOC_V1,
    TAKER_IOC_V1, TailIocV1Config, TakerIocV1Config,
};
pub use error::{Result, StrategyError};
pub use registry::{
    NumericStrategyKernel, SelectedStrategy, StrategyConfig, StrategyKind, StrategySpec,
    StrategyState, available_strategies, create_strategy, get_numeric_kernel, get_strategy_spec,
};
pub use state::{STATE_SCHEMA_VERSION, TailIocV1State, TakerIocV1MarketState, TakerIocV1State};
pub use symmetric_maker_v1::{
    SYMMETRIC_MAKER_V1, SymmetricMakerV1Config, SymmetricMakerV1State, SymmetricMakerV1Strategy,
};
pub use symmetric_maker_v2::{
    SYMMETRIC_MAKER_V2, SymmetricMakerV2Config, SymmetricMakerV2State, SymmetricMakerV2Strategy,
};
pub use tail_ioc_v1::TailIocV1Strategy;
pub use tail_v2::{TAIL_V2, TailV2Config, TailV2State, TailV2Strategy};
pub use tail_v3::{TAIL_V3, TailV3Config, TailV3State, TailV3Strategy};
pub use taker_ioc_v1::TakerIocV1Strategy;
