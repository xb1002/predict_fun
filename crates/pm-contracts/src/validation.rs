use crate::{ContractError, Result};

/// 只在 JSON 解码或不可信数据进入领域模型时执行。
pub trait Validate {
    fn validate(&self) -> Result<()>;
}

pub(crate) fn non_empty(value: &str, field: &'static str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(ContractError::invalid(field, "必须是非空字符串"));
    }
    Ok(())
}

pub(crate) fn finite(value: f64, field: &'static str) -> Result<()> {
    if !value.is_finite() {
        return Err(ContractError::invalid(field, "必须是有限数值"));
    }
    Ok(())
}

pub(crate) fn positive(value: f64, field: &'static str) -> Result<()> {
    finite(value, field)?;
    if value <= 0.0 {
        return Err(ContractError::invalid(field, "必须大于 0"));
    }
    Ok(())
}

pub(crate) fn non_negative(value: f64, field: &'static str) -> Result<()> {
    finite(value, field)?;
    if value < 0.0 {
        return Err(ContractError::invalid(field, "不能小于 0"));
    }
    Ok(())
}

pub(crate) fn probability(value: f64, field: &'static str) -> Result<()> {
    finite(value, field)?;
    if !(0.0..=1.0).contains(&value) {
        return Err(ContractError::invalid(field, "必须位于 [0, 1]"));
    }
    Ok(())
}

pub(crate) fn probability_or_nan(value: f64, field: &'static str) -> Result<()> {
    if value.is_nan() {
        return Ok(());
    }
    probability(value, field)
}

pub(crate) fn schema_version(value: u32, field: &'static str) -> Result<()> {
    if value != crate::CONTRACT_SCHEMA_VERSION {
        return Err(ContractError::invalid(field, "不支持的契约版本"));
    }
    Ok(())
}

impl<T: Validate> Validate for Vec<T> {
    fn validate(&self) -> Result<()> {
        for value in self {
            value.validate()?;
        }
        Ok(())
    }
}

impl<T: Validate> Validate for Option<T> {
    fn validate(&self) -> Result<()> {
        if let Some(value) = self {
            value.validate()?;
        }
        Ok(())
    }
}

impl<T: Validate> Validate for std::collections::BTreeMap<String, T> {
    fn validate(&self) -> Result<()> {
        for value in self.values() {
            value.validate()?;
        }
        Ok(())
    }
}

// 这些类型的外部输入约束已经由 Serde 的类型解码保证。
macro_rules! typed_validation {
    ($($ty:ty),* $(,)?) => {
        $(impl Validate for $ty {
            fn validate(&self) -> Result<()> { Ok(()) }
        })*
    };
}

typed_validation!(
    (),
    bool,
    String,
    i8,
    i16,
    i32,
    i64,
    i128,
    u8,
    u16,
    u32,
    u64,
    u128,
    f32,
    f64,
    serde_json::Value,
    crate::OrderSide,
    crate::OrderKind,
    crate::TimeInForce,
    crate::QuantityUnit,
    crate::PositionEffect,
    crate::Outcome,
    crate::OrderEventStatus,
    crate::EventKind,
);
