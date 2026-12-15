//! 实盘评价独立进程；交易控制与权威账户仍由运行时负责。
pub mod execution;
pub mod health;
pub mod ingest;
pub mod live_trading;
pub mod order_latency;
pub mod service;
pub mod settlement;
pub mod valuation;
pub use anyhow::Result;
pub mod auxiliary_trading;
