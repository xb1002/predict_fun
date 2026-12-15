pub mod activity_fhs;
pub mod count_mark_rv;
pub mod data;
pub mod engine;
pub mod error;
pub mod features;
pub mod har_fhs;
pub mod lightgbm;
mod numerics;
pub mod rv;
mod storage;

pub use engine::{PricingArtifact, PricingEngine};
pub use error::{ModelError, Result};

pub const NS_PER_SECOND: i64 = 1_000_000_000;

pub fn sha256(bytes: &[u8]) -> String {
    use sha2::Digest;
    format!("{:x}", sha2::Sha256::digest(bytes))
}
