//! 独立于策略和交易框架的因子计算核心。
pub use pm_contracts::factors::*;
mod plan;
pub use plan::*;
pub mod builtin;
mod cache;
pub mod count_mark;
pub mod engine;
pub mod profiles;
pub mod publish;
mod rv;
pub mod store;

#[derive(Clone, Debug, PartialEq)]
pub struct Error(pub String);
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for Error {}
impl From<pm_contracts::ContractError> for Error {
    fn from(value: pm_contracts::ContractError) -> Self {
        Self(value.to_string())
    }
}
pub type Result<T> = std::result::Result<T, Error>;
fn ensure(valid: bool, message: &str) -> Result<()> {
    if valid {
        Ok(())
    } else {
        Err(Error(message.into()))
    }
}
