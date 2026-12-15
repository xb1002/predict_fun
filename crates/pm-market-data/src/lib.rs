pub mod application;
pub mod capture;
mod closed_klines;
pub mod config;
pub mod diagnostics;

mod factor_bars;
pub mod factor_feed;
pub mod factor_sources;
pub mod feed;
pub mod ingestion;
pub mod input_health;

pub mod reconnect;
pub mod records;
pub mod requirements;
pub mod sources;
pub mod time;

pub use application::MarketDataApplication;
pub use config::LiveConfig;
pub use feed::{FeedReceiver, LiveDataFeed};
pub use records::{CaptureRecord, MetadataRecord, NormalizedEvent};
pub use requirements::{DataPurpose, DataRequirement, DataRequirements, DataRole};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Contract(#[from] pm_contracts::ContractError),
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error(transparent)]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    Zip(#[from] zip::result::ZipError),
    #[error(transparent)]
    Join(#[from] tokio::task::JoinError),
    #[error(transparent)]
    Archive(#[from] anyhow::Error),
}
pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn ensure(condition: bool, message: impl Into<String>) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(Error::Invalid(message.into()))
    }
}
