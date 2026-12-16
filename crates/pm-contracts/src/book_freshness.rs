//! 行情重建器发布的内存通知，不属于原始行情或交易审计事件。

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookFreshness {
    pub instrument_id: String,
    pub received_ns: i64,
    pub source_ns: i64,
    /// 仅在原子更新后的订单簿已同步且双边有效时为true。
    pub valid: bool,
    /// Predict 本方向买一和已到达买一的待结算买价，按千分之一计价。
    pub best_bid_milli: Option<u16>,
    pub pending_bid_milli: Vec<u16>,
}
