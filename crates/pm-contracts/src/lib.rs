//! Predict 策略系统的跨模块领域契约。
//!
//! 外部 JSON 使用 [`from_json`] 或 [`from_primitive`] 解码并校验。
//! Rust 内部通过公开字段构建数据；不可信输入构建后调用 [`Validate::validate`]。
//! 内存可保留模型的 NaN 哨兵，JSON 编码始终拒绝非有限浮点数。
//!
//! ```
//! use pm_contracts::{OrderEventStatus, OrderUpdate, from_json, to_json};
//!
//! # fn main() -> pm_contracts::Result<()> {
//! let update: OrderUpdate = from_json(r#"{
//!     "market_id":"btc-5m", "instrument_id":"yes.PREDICT",
//!     "client_order_id":"order-1", "status":"SUBMITTED",
//!     "ts_event_ns":100, "ts_init_ns":150
//! }"#)?;
//! assert_eq!(update.status, OrderEventStatus::Submitted);
//! assert_eq!(update.ts_init_ns, 150);
//! assert_eq!(from_json::<OrderUpdate>(&to_json(&update)?)?, update);
//! # Ok(())
//! # }
//! ```

pub mod auxiliary;
pub mod book_freshness;
pub mod domain;
pub mod error;
pub mod events;
pub mod execution_command;
pub mod factors;
pub mod input_health;
pub mod manifests;
pub mod monitoring;
#[cfg(feature = "predict-fee-integer")]
pub mod predict_fee;
pub mod pricing;
pub mod protocols;
pub mod serialization;
mod strict;
mod validation;

pub use book_freshness::BookFreshness;
pub use domain::*;
pub use error::{ContractError, Result};
pub use events::*;
pub use execution_command::*;
pub use manifests::*;
pub use pricing::*;
pub use protocols::{DataFeed, ExecutionGateway, ManagedStrategy, Pricer, Strategy};
pub use serialization::{from_json, from_primitive, to_json, to_primitive};
pub use validation::Validate;
