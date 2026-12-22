//! 行情重建器发布的内存通知，不属于原始行情或交易审计事件。

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookFreshness {
    pub instrument_id: String,
    pub received_ns: i64,
    pub source_ns: i64,
    /// 仅在原子更新后的订单簿已同步且至少有一侧有效时为 true，策略另行检查所需方向。
    pub valid: bool,
}
