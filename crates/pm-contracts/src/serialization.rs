use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::{Result, Validate, strict::Strict};

/// 转为按字符串键排序的 JSON 值，拒绝所有嵌套层级的 NaN/Infinity。
pub fn to_primitive<T: Serialize + ?Sized>(value: &T) -> Result<Value> {
    let mut value = serde_json::to_value(Strict(value))?;
    // 下游可能启用 serde_json/preserve_order，仍显式保证嵌套对象按键排序。
    value.sort_all_objects();
    Ok(value)
}

/// 输出紧凑、键有序、保留 Unicode 的 JSON；不保证跨语言浮点文本逐字节一致。
pub fn to_json<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    Ok(serde_json::to_string(&to_primitive(value)?)?)
}

/// 外部 JSON 解码边界：类型检查后执行一次递归领域校验。
pub fn from_json<T: DeserializeOwned + Validate>(payload: &str) -> Result<T> {
    let value: T = serde_json::from_str(payload)?;
    value.validate()?;
    Ok(value)
}

pub fn from_primitive<T: DeserializeOwned + Validate>(payload: Value) -> Result<T> {
    let value: T = serde_json::from_value(payload)?;
    value.validate()?;
    Ok(value)
}
