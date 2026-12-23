use serde::{Deserialize, Serialize};

use crate::validation::{
    finite, non_empty, non_negative, positive, probability, probability_or_nan,
};
use crate::{ContractError, Result, Validate};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderSide {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderKind {
    Limit,
    Market,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TimeInForce {
    Gtc,
    Gtd,
    #[serde(alias = "FAK")]
    Ioc,
    Fok,
}

/// GTC 首次撤单触发方式；严格回执模式不启用提交计时兜底。
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GtcCancelMode {
    #[default]
    AfterSubmit,
    OnAck,
    OnAckOnly,
}

impl GtcCancelMode {
    pub fn cancels_on_ack(self) -> bool {
        matches!(self, Self::OnAck | Self::OnAckOnly)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QuantityUnit {
    Base,
    Quote,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PositionEffect {
    OpenOrIncrease,
    ReduceOnly,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Outcome {
    Yes,
    No,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrderEventStatus {
    Submitted,
    Accepted,
    PartiallyFilled,
    Filled,
    Canceled,
    Rejected,
    Denied,
    Expired,
}

/// 决策与最终准入共用的有效约束。
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OrderConstraints {
    pub min_quantity: f64,
    pub quantity_increment: f64,
    pub tick_size: f64,
}
pub const LEGACY_MIN_ORDER_QUANTITY: f64 = 5.0;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MarketContext {
    pub market_id: String,
    pub symbol: String,
    pub yes_instrument_id: String,
    pub no_instrument_id: String,
    pub start_ns: i64,
    pub expiry_ns: i64,
    pub strike: f64,
    #[serde(default)]
    pub tick_size: Option<f64>,
    #[serde(default)]
    pub quantity_increment: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_order_quantity: Option<f64>,
}

impl Validate for MarketContext {
    fn validate(&self) -> Result<()> {
        non_empty(&self.market_id, "market_id")?;
        non_empty(&self.symbol, "symbol")?;
        non_empty(&self.yes_instrument_id, "yes_instrument_id")?;
        non_empty(&self.no_instrument_id, "no_instrument_id")?;
        if self.expiry_ns <= self.start_ns {
            return Err(ContractError::invalid("expiry_ns", "必须晚于 start_ns"));
        }
        finite(self.strike, "strike")?;
        if let Some(value) = self.tick_size {
            positive(value, "tick_size")?;
        }
        if let Some(value) = self.quantity_increment {
            positive(value, "quantity_increment")?;
        }
        if let Some(value) = self.min_order_quantity {
            positive(value, "min_order_quantity")?;
        }
        Ok(())
    }
}

/// 同价总量与下一档买价，仅在盘口提供真实数量时可用。
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BidDepth {
    pub quantity: f64,
    pub next_price: Option<f64>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MarketSnapshot {
    pub timestamp_ns: i64,
    pub symbol: String,
    pub market_id: String,
    pub yes_instrument_id: String,
    pub no_instrument_id: String,
    pub expiry_ns: i64,
    pub spot: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spot_obi: Option<f32>,
    pub strike: f64,
    pub yes_bid: f64,
    pub yes_ask: f64,
    pub no_bid: f64,
    pub no_ask: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yes_bid_depth: Option<BidDepth>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_bid_depth: Option<BidDepth>,
    #[serde(default)]
    pub pricing_horizon_lag_ns: i64,
    #[serde(default)]
    pub spot_timestamp_ns: i64,
    #[serde(default)]
    pub spot_age_ns: i64,
    #[serde(default)]
    pub book_timestamp_ns: i64,
    #[serde(default)]
    pub book_age_ns: i64,
    #[serde(default = "nan")]
    pub elapsed_seconds: f64,
    #[serde(default)]
    pub tick_size: Option<f64>,
    /// 下单使用的有效数量步长；可以比行情元数据的份额精度更粗。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_increment: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_order_quantity: Option<f64>,
}

impl MarketSnapshot {
    pub fn order_constraints(&self) -> OrderConstraints {
        OrderConstraints {
            min_quantity: self.min_order_quantity.unwrap_or(LEGACY_MIN_ORDER_QUANTITY),
            quantity_increment: self.quantity_increment.unwrap_or(0.01),
            tick_size: self.tick_size.unwrap_or(f64::NAN),
        }
    }
    pub fn horizon_seconds(&self) -> f64 {
        // 先在宽整数中相减，避免极端时间戳溢出或提前转浮点丢失纳秒精度。
        let remaining = i128::from(self.expiry_ns)
            - i128::from(self.timestamp_ns)
            - i128::from(self.pricing_horizon_lag_ns);
        remaining as f64 / 1_000_000_000.0
    }
}

impl Validate for MarketSnapshot {
    fn validate(&self) -> Result<()> {
        non_empty(&self.symbol, "symbol")?;
        non_empty(&self.market_id, "market_id")?;
        non_empty(&self.yes_instrument_id, "yes_instrument_id")?;
        non_empty(&self.no_instrument_id, "no_instrument_id")?;
        for (bid, depth) in [
            (self.yes_bid, self.yes_bid_depth),
            (self.no_bid, self.no_bid_depth),
        ] {
            if let Some(d) = depth {
                positive(d.quantity, "bid_depth.quantity")?;
                if !(bid > 0. && bid < 1.) || d.next_price.is_some_and(|p| !(p > 0. && p < bid)) {
                    return Err(ContractError::invalid("bid_depth", "买二须低于有效买一"));
                }
            }
        }
        if let Some(value) = self.tick_size {
            positive(value, "tick_size")?;
        }
        if let Some(value) = self.quantity_increment {
            positive(value, "quantity_increment")?;
        }
        if let Some(value) = self.min_order_quantity {
            positive(value, "min_order_quantity")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PricingRequest {
    pub timestamp_ns: i64,
    pub market: MarketSnapshot,
    #[serde(default)]
    pub requested_model_version: Option<String>,
}

impl Validate for PricingRequest {
    fn validate(&self) -> Result<()> {
        self.market.validate()?;
        if let Some(value) = &self.requested_model_version {
            non_empty(value, "requested_model_version")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PricingResult {
    pub timestamp_ns: i64,
    pub market_id: String,
    pub up_probability: f64,
    pub down_probability: f64,
    /// 仅组合定价提供，保留同帧修正前的正常模型概率。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_up_probability: Option<f64>,
    pub raw_up_probability: f64,
    pub raw_down_probability: f64,
    pub rv_mean: f64,
    pub raw_rv_mean: f64,
    pub z_threshold: f64,
    pub raw_z_threshold: f64,
    pub model_version: String,
    #[serde(default)]
    pub predicted_total_rv: f64,
    #[serde(default)]
    pub raw_predicted_total_rv: f64,
    #[serde(default)]
    pub rv_floor_applied: bool,
    #[serde(default)]
    pub rv_timestamp_ns: i64,
    #[serde(default)]
    pub rv_lag_ns: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pricing_diagnostics: Option<serde_json::Value>,
}

impl Validate for PricingResult {
    fn validate(&self) -> Result<()> {
        non_empty(&self.market_id, "market_id")?;
        non_empty(&self.model_version, "model_version")?;
        probability(self.up_probability, "up_probability")?;
        probability(self.down_probability, "down_probability")?;
        if let Some(p) = self.base_up_probability {
            probability(p, "base_up_probability")?;
        }
        probability_or_nan(self.raw_up_probability, "raw_up_probability")?;
        probability_or_nan(self.raw_down_probability, "raw_down_probability")
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionSnapshot {
    pub timestamp_ns: i64,
    pub market_id: String,
    pub yes_position_qty: f64,
    pub no_position_qty: f64,
    /// 按成交时间 FIFO 配对后，净多方向尚未配对的最高单位成本。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unpaired_max_cost: Option<f64>,
    pub pending_yes_qty: f64,
    pub pending_no_qty: f64,
    /// 临时成交回滚时，YES 或 NO 方向净敞口最多增加的份数。
    #[serde(default)]
    pub rollback_yes_qty: f64,
    #[serde(default)]
    pub rollback_no_qty: f64,
    pub free_collateral: f64,
    pub opening_allowed: bool,
    #[serde(default)]
    pub pending_close: bool,
    #[serde(default)]
    pub pending_reduce_yes_qty: f64,
    #[serde(default)]
    pub pending_reduce_no_qty: f64,
}

impl Validate for ExecutionSnapshot {
    fn validate(&self) -> Result<()> {
        non_empty(&self.market_id, "market_id")
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionContext {
    pub market: MarketSnapshot,
    pub pricing: PricingResult,
    pub execution: ExecutionSnapshot,
}

impl Validate for DecisionContext {
    fn validate(&self) -> Result<()> {
        self.market.validate()?;
        self.pricing.validate()?;
        self.execution.validate()?;
        if self.pricing.market_id != self.market.market_id {
            return Err(ContractError::invalid(
                "pricing.market_id",
                "必须与 market.market_id 一致",
            ));
        }
        if self.execution.market_id != self.market.market_id {
            return Err(ContractError::invalid(
                "execution.market_id",
                "必须与 market.market_id 一致",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TradeIntent {
    pub market_id: String,
    pub instrument_id: String,
    pub outcome: Outcome,
    pub side: OrderSide,
    pub order_kind: OrderKind,
    pub time_in_force: TimeInForce,
    pub quantity: f64,
    pub quantity_unit: QuantityUnit,
    /// LIMIT 的委托价。Predict V1 的 MARKET IOC 买单可用此字段指定最高买价。
    #[serde(deserialize_with = "required_option")]
    pub limit_price: Option<f64>,
    pub post_only: bool,
    pub position_effect: PositionEffect,
    #[serde(deserialize_with = "required_option")]
    pub valid_until_ns: Option<i64>,
    pub reason: String,
    #[serde(default)]
    pub fair: Option<f64>,
    #[serde(default)]
    pub raw_fair: Option<f64>,
    #[serde(default)]
    pub bid: Option<f64>,
    #[serde(default)]
    pub ask: Option<f64>,
    #[serde(default)]
    pub edge: Option<f64>,
    #[serde(default)]
    pub raw_edge: Option<f64>,
    #[serde(default)]
    pub threshold: Option<f64>,
}

impl Validate for TradeIntent {
    fn validate(&self) -> Result<()> {
        non_empty(&self.market_id, "market_id")?;
        non_empty(&self.instrument_id, "instrument_id")?;
        non_empty(&self.reason, "reason")?;
        positive(self.quantity, "quantity")?;
        match self.limit_price {
            Some(value) => probability(value, "limit_price")?,
            None if self.order_kind == OrderKind::Limit => {
                return Err(ContractError::invalid(
                    "limit_price",
                    "LIMIT 订单必须提供限价",
                ));
            }
            None => {}
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FillCorrectionReason {
    FeeFinalized,
    SettlementFailed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FillCorrection {
    pub correction_id: String,
    pub expected_filled_quantity: f64,
    pub reason: FillCorrectionReason,
}

/// filled_quantity 为累计净成交量；ts_init_ns 为策略可见时间。
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OrderUpdate {
    pub market_id: String,
    pub instrument_id: String,
    pub client_order_id: String,
    pub status: OrderEventStatus,
    pub ts_event_ns: i64,
    pub ts_init_ns: i64,
    #[serde(default)]
    pub filled_quantity: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fill_correction: Option<FillCorrection>,
    #[serde(default)]
    pub average_fill_price: Option<f64>,
    #[serde(default)]
    pub reason: String,
}

impl Validate for OrderUpdate {
    fn validate(&self) -> Result<()> {
        non_empty(&self.market_id, "market_id")?;
        non_empty(&self.instrument_id, "instrument_id")?;
        non_empty(&self.client_order_id, "client_order_id")?;
        non_negative(self.filled_quantity, "filled_quantity")?;
        if let Some(correction) = &self.fill_correction {
            non_empty(&correction.correction_id, "correction_id")?;
            non_negative(
                correction.expected_filled_quantity,
                "expected_filled_quantity",
            )?;
        }
        if let Some(value) = self.average_fill_price {
            probability(value, "average_fill_price")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitResult {
    pub submitted: bool,
    #[serde(default)]
    pub client_order_ids: Vec<String>,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub submitted_intents: Vec<TradeIntent>,
}

impl Validate for SubmitResult {
    fn validate(&self) -> Result<()> {
        if self.client_order_ids.iter().any(String::is_empty) {
            return Err(ContractError::invalid(
                "client_order_ids",
                "只能包含非空字符串",
            ));
        }
        self.submitted_intents.validate()
    }
}

fn nan() -> f64 {
    f64::NAN
}

fn required_option<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer)
}
