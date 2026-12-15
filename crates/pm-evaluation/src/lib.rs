//! 历史和实盘共享的评价计算，不加载模型、不撮合、不启动交易节点。

pub mod details;
pub mod edge_ev;
pub mod historical;
pub mod probability;
pub mod reports;
pub mod samples;
pub mod sampling;
pub mod slug_summary;
pub mod storage;
pub mod trading;
pub mod uncertainty;

pub use anyhow::Result;

pub mod hourly;

pub mod incremental;
