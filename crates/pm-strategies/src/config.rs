use pm_contracts::{ContractError, Result, TimeInForce, Validate};
use serde::{Deserialize, Serialize};

pub const TAKER_IOC_V1: &str = "taker_ioc_v1";
pub const TAIL_IOC_V1: &str = "tail_ioc_v1";
pub const BASE_QUANTITY: f64 = 5.0;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderQuantityMode {
    Fixed,
    DynamicNetRoom,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InflightOrderMode {
    Single,
    Multiple,
}

fn is_fixed_quantity(value: &OrderQuantityMode) -> bool {
    *value == OrderQuantityMode::Fixed
}

fn is_single_inflight(value: &InflightOrderMode) -> bool {
    *value == InflightOrderMode::Single
}

fn is_default_min_quantity(value: &f64) -> bool {
    *value == 5.0
}

fn is_default_max_quantity(value: &f64) -> bool {
    *value == 15.0
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum NetCapMode {
    Fixed,
    Dynamic,
}

impl<'de> Deserialize<'de> for NetCapMode {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        use serde::de::Error;
        match String::deserialize(deserializer)?
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "fixed" => Ok(Self::Fixed),
            "dynamic" => Ok(Self::Dynamic),
            _ => Err(D::Error::custom("net_cap_mode 仅支持 fixed 或 dynamic")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum LimitPriceCap {
    Price(f64),
    Fair,
}

// untagged 的 unit variant 会编码为 null；单独使用字符串枚举保持旧 "fair" 格式。
mod cap_serde {
    use super::LimitPriceCap;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Deserialize)]
    #[serde(rename_all = "lowercase")]
    enum Fair {
        Fair,
    }

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Value {
        Price(f64),
        Fair(Fair),
    }

    impl Serialize for LimitPriceCap {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            match self {
                LimitPriceCap::Price(value) => serializer.serialize_f64(*value),
                LimitPriceCap::Fair => serializer.serialize_str("fair"),
            }
        }
    }

    impl<'de> Deserialize<'de> for LimitPriceCap {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            match Value::deserialize(deserializer)? {
                Value::Price(value) => Ok(LimitPriceCap::Price(value)),
                Value::Fair(_) => Ok(LimitPriceCap::Fair),
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TakerIocV1Config {
    pub order_quantity: f64,
    // 省略兼容默认字段，避免仅升级代码就改变历史模型/回测输入指纹。
    #[serde(skip_serializing_if = "is_fixed_quantity")]
    pub order_quantity_mode: OrderQuantityMode,
    #[serde(skip_serializing_if = "is_default_min_quantity")]
    pub min_order_quantity: f64,
    #[serde(skip_serializing_if = "is_default_max_quantity")]
    pub max_order_quantity: f64,
    #[serde(skip_serializing_if = "is_single_inflight")]
    pub inflight_order_mode: InflightOrderMode,
    /// 每市场、每方向的在途剩余份额上限；None 保留旧配置行为。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_inflight_quantity: Option<f64>,
    pub start_edge: f64,
    pub slippage_tolerance: f64,
    pub limit_price_cap: LimitPriceCap,
    pub require_raw_fair_confirmation: bool,
    pub cooldown_ns: i64,
    pub side_cap: f64,
    pub net_cap_mode: NetCapMode,
    pub fixed_net_cap: f64,
    pub dynamic_start_net_cap: f64,
    pub dynamic_max_net_cap: f64,
    pub dynamic_max_edge: f64,
    pub trade_window_ns: i64,
    #[serde(deserialize_with = "deserialize_time_in_force")]
    pub time_in_force: TimeInForce,
    pub limit_price_cap_above_ask: Option<f64>,
}

impl Default for TakerIocV1Config {
    fn default() -> Self {
        Self {
            order_quantity: BASE_QUANTITY,
            order_quantity_mode: OrderQuantityMode::Fixed,
            min_order_quantity: 5.0,
            max_order_quantity: 15.0,
            inflight_order_mode: InflightOrderMode::Single,
            max_inflight_quantity: None,
            start_edge: 0.15,
            slippage_tolerance: 1.0,
            limit_price_cap: LimitPriceCap::Fair,
            require_raw_fair_confirmation: true,
            cooldown_ns: 0,
            side_cap: 600.0,
            net_cap_mode: NetCapMode::Fixed,
            fixed_net_cap: 30.0,
            dynamic_start_net_cap: 30.0,
            dynamic_max_net_cap: 90.0,
            dynamic_max_edge: 0.30,
            trade_window_ns: 0,
            time_in_force: TimeInForce::Gtc,
            limit_price_cap_above_ask: None,
        }
    }
}

impl Validate for TakerIocV1Config {
    fn validate(&self) -> Result<()> {
        if let Some(cap) = self.max_inflight_quantity {
            check(
                cap.is_finite() && cap > 0.0,
                "max_inflight_quantity",
                "必须是有限正数或 null（不限制）",
            )?;
        }
        check(
            self.min_order_quantity.is_finite()
                && self.max_order_quantity.is_finite()
                && self.min_order_quantity > 0.0
                && self.min_order_quantity <= self.max_order_quantity,
            "min_order_quantity",
            "必须为正数且不超过 max_order_quantity",
        )?;
        check(
            self.order_quantity.is_finite() && self.order_quantity > 0.0,
            "order_quantity",
            "必须是有限正数",
        )?;
        check(
            self.start_edge > 0.0 && self.start_edge < 1.0,
            "start_edge",
            "必须位于 (0, 1)",
        )?;
        check(
            (0.0..=1.0).contains(&self.slippage_tolerance),
            "slippage_tolerance",
            "必须位于 [0, 1]",
        )?;
        if let LimitPriceCap::Price(cap) = self.limit_price_cap {
            check(
                cap > 0.0 && cap < 1.0,
                "limit_price_cap",
                "必须位于 (0, 1) 或为 fair",
            )?;
        }
        validate_time_in_force(self.time_in_force)?;
        if let Some(cap) = self.limit_price_cap_above_ask {
            check(
                cap > 0.0 && cap < 1.0,
                "limit_price_cap_above_ask",
                "必须位于 (0, 1)",
            )?;
        }
        non_negative_time(self.cooldown_ns, "cooldown_ns")?;
        non_negative_time(self.trade_window_ns, "trade_window_ns")?;
        for (value, field) in [
            (self.side_cap, "side_cap"),
            (self.fixed_net_cap, "fixed_net_cap"),
            (self.dynamic_start_net_cap, "dynamic_start_net_cap"),
            (self.dynamic_max_net_cap, "dynamic_max_net_cap"),
            (self.dynamic_max_edge, "dynamic_max_edge"),
        ] {
            check(value.is_finite() && value > 0.0, field, "必须是有限正数")?;
        }
        check(
            self.fixed_net_cap <= self.side_cap,
            "fixed_net_cap",
            "不能超过 side_cap",
        )?;
        check(
            self.dynamic_start_net_cap <= self.dynamic_max_net_cap,
            "dynamic_start_net_cap",
            "不能超过 dynamic_max_net_cap",
        )?;
        check(
            self.dynamic_max_net_cap <= self.side_cap,
            "dynamic_max_net_cap",
            "不能超过 side_cap",
        )?;
        if self.net_cap_mode == NetCapMode::Dynamic {
            check(
                self.dynamic_max_edge > self.start_edge,
                "dynamic_max_edge",
                "动态模式必须大于 start_edge",
            )?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TailIocV1Config {
    pub start_edge: f64,
    pub probability_threshold: f64,
    pub max_probability_threshold: f64,
    pub slippage_tolerance: f64,
    pub limit_price_cap: LimitPriceCap,
    #[serde(deserialize_with = "deserialize_time_in_force")]
    pub time_in_force: TimeInForce,
    pub require_raw_fair_confirmation: bool,
    pub base_quantity: f64,
    pub min_order_quantity: f64,
    pub max_order_quantity: f64,
    pub max_edge: f64,
    pub max_edge_multiplier: f64,
    pub max_probability_multiplier: f64,
    pub side_cap: f64,
    pub net_cap: f64,
    pub cooldown_ns: i64,
    pub trade_window_ns: i64,
}

impl Default for TailIocV1Config {
    fn default() -> Self {
        Self {
            start_edge: 0.10,
            probability_threshold: 0.85,
            max_probability_threshold: 1.0,
            slippage_tolerance: 0.03,
            limit_price_cap: LimitPriceCap::Price(0.99),
            time_in_force: TimeInForce::Gtc,
            require_raw_fair_confirmation: true,
            base_quantity: 15.0,
            min_order_quantity: 5.0,
            max_order_quantity: 10.0,
            max_edge: 0.20,
            max_edge_multiplier: 2.0,
            max_probability_multiplier: 1.5,
            side_cap: 45.0,
            net_cap: 45.0,
            cooldown_ns: 0,
            trade_window_ns: 0,
        }
    }
}

impl Validate for TailIocV1Config {
    fn validate(&self) -> Result<()> {
        for (value, field) in [
            (self.start_edge, "start_edge"),
            (self.probability_threshold, "probability_threshold"),
            (self.max_probability_threshold, "max_probability_threshold"),
            (self.base_quantity, "base_quantity"),
            (self.min_order_quantity, "min_order_quantity"),
            (self.max_order_quantity, "max_order_quantity"),
            (self.max_edge, "max_edge"),
            (self.max_edge_multiplier, "max_edge_multiplier"),
            (
                self.max_probability_multiplier,
                "max_probability_multiplier",
            ),
            (self.side_cap, "side_cap"),
            (self.net_cap, "net_cap"),
        ] {
            check(value.is_finite(), field, "必须是有限数")?;
        }
        check(
            0.0 < self.start_edge && self.start_edge < self.max_edge && self.max_edge < 1.0,
            "start_edge",
            "必须满足 0 < start_edge < max_edge < 1",
        )?;
        check(
            0.0 < self.probability_threshold
                && self.probability_threshold < self.max_probability_threshold
                && self.max_probability_threshold <= 1.0,
            "probability_threshold",
            "必须小于 max_probability_threshold，且均位于 (0, 1]",
        )?;
        check(
            (0.0..=1.0).contains(&self.slippage_tolerance),
            "slippage_tolerance",
            "必须位于 [0, 1]",
        )?;
        if let LimitPriceCap::Price(cap) = self.limit_price_cap {
            check(
                cap > 0.0 && cap < 1.0,
                "limit_price_cap",
                "必须位于 (0, 1) 或为 fair",
            )?;
        }
        validate_time_in_force(self.time_in_force)?;
        check(
            0.0 < self.min_order_quantity && self.min_order_quantity <= self.max_order_quantity,
            "min_order_quantity",
            "必须为正数且不超过 max_order_quantity",
        )?;
        check(self.base_quantity > 0.0, "base_quantity", "必须大于 0")?;
        check(
            self.max_edge_multiplier >= 1.0,
            "max_edge_multiplier",
            "必须至少为 1",
        )?;
        check(
            self.max_probability_multiplier >= 1.0,
            "max_probability_multiplier",
            "必须至少为 1",
        )?;
        check(
            self.side_cap > 0.0 && self.net_cap > 0.0 && self.net_cap <= self.side_cap,
            "net_cap",
            "仓位上限必须为正且 net_cap 不超过 side_cap",
        )?;
        non_negative_time(self.cooldown_ns, "cooldown_ns")?;
        non_negative_time(self.trade_window_ns, "trade_window_ns")
    }
}

pub(crate) fn check(condition: bool, field: &'static str, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(ContractError::Validation { field, message })
    }
}

fn validate_time_in_force(value: TimeInForce) -> Result<()> {
    check(
        matches!(value, TimeInForce::Ioc | TimeInForce::Gtc),
        "time_in_force",
        "仅支持 IOC 或 GTC",
    )
}

fn deserialize_time_in_force<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<TimeInForce, D::Error> {
    use serde::de::Error;
    match String::deserialize(deserializer)?
        .trim()
        .to_ascii_uppercase()
        .as_str()
    {
        "IOC" => Ok(TimeInForce::Ioc),
        "GTC" => Ok(TimeInForce::Gtc),
        _ => Err(D::Error::custom("time_in_force 仅支持 IOC 或 GTC")),
    }
}

pub(crate) fn non_negative_time(value: i64, field: &'static str) -> Result<()> {
    check(value >= 0, field, "不能为负数")
}
