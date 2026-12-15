//! 辅助程序的身份与经济事实；不依赖交易客户端或运行框架。
use crate::{ContractError, Result, Validate, validation::non_empty};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
mod legacy;
pub use legacy::decode_fill;

pub const VERSION: u32 = 1;
pub const ADAPTER_VERSION: &str = "auxiliary_v1";

pub fn predict_conditional_tokens(
    chain_id: u64,
    neg: bool,
    yield_bearing: bool,
) -> Result<&'static str> {
    match (chain_id, neg, yield_bearing) {
        (56, _, false) => Ok("0x22DA1810B194ca018378464a58f6Ac2B10C9d244"),
        (56, false, true) => Ok("0x9400F8Ad57e9e0F352345935d6D3175975eb1d9F"),
        (56, true, true) => Ok("0xF64b0b318AAf83BD9071110af24D24445719A07F"),
        (97, _, false) => Ok("0x2827AAef52D71910E8FBad2FfeBC1B6C2DA37743"),
        (97, false, true) => Ok("0x38BF1cbD66d174bb5F3037d7068E708861D68D7f"),
        (97, true, true) => Ok("0x26e865CbaAe99b62fbF9D18B55c25B5E079A93D5"),
        _ => Err(ContractError::invalid(
            "chain_id",
            "Unsupported Predict chain",
        )),
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    Predict,
}
impl Venue {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Predict => "predict",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct MarketKey {
    pub venue: Venue,
    pub network: String,
    pub product: String,
    pub native_market_id: String,
}
impl MarketKey {
    pub fn key(&self) -> String {
        format!(
            "{}:{}:{}:{}",
            self.venue.as_str(),
            self.network,
            self.product,
            self.native_market_id
        )
    }
}
impl Validate for MarketKey {
    fn validate(&self) -> Result<()> {
        for field in [&self.network, &self.product, &self.native_market_id] {
            if field.is_empty()
                || !field
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
            {
                return Err(ContractError::invalid(
                    "market_key",
                    "身份分量必须非空且不含分隔符",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Observation,
    DryRun,
    Live,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct RunIdentity {
    pub instance_id: String,
    pub run_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct OutcomeIdentity {
    pub outcome: String,
    pub instrument_id: String,
    pub token_id: Option<String>,
    pub index_set: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct MarketDefinition {
    pub schema_version: u32,
    pub identity: MarketKey,
    pub slug: String,
    pub symbol: String,
    pub start_ns: i64,
    pub expiry_ns: i64,
    pub outcomes: [OutcomeIdentity; 2],
    pub condition_id: Option<String>,
    pub chain_id: u64,
    pub conditional_tokens: String,
    pub feed_id: Option<String>,
    pub product_revision: String,
    pub fee_rate_bps: Option<u32>,
}
impl Validate for MarketDefinition {
    fn validate(&self) -> Result<()> {
        version(self.schema_version)?;
        self.identity.validate()?;
        if self.start_ns < 0 || self.expiry_ns <= self.start_ns {
            return Err(ContractError::invalid("market_time", "市场起止时间不合法"));
        }
        let [yes, no] = &self.outcomes;
        if yes.outcome != "YES"
            || no.outcome != "NO"
            || yes.index_set != 1
            || no.index_set != 2
            || (yes.token_id.is_some() && yes.token_id == no.token_id)
            || yes.instrument_id == no.instrument_id
        {
            return Err(ContractError::invalid(
                "outcomes",
                "必须为有独立身份的 YES/NO 与 indexSet 1/2",
            ));
        }
        for field in [
            &yes.instrument_id,
            &no.instrument_id,
            &self.conditional_tokens,
            &self.product_revision,
        ] {
            non_empty(field, "market_identity")?;
        }
        for field in [&yes.token_id, &no.token_id, &self.condition_id]
            .into_iter()
            .flatten()
        {
            non_empty(field, "market_identity")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct Capabilities {
    pub sampled_fair: bool,
    pub evaluation_quotes: bool,
    pub capture: bool,
    pub account_facts: bool,
    pub compact_state: bool,
    pub prepare_state_archive: bool,
    pub official_settlement: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct InstanceDescription {
    pub schema_version: u32,
    pub adapter_version: String,
    pub instance_id: String,
    pub venue: Venue,
    pub network: String,
    pub product: String,
    pub symbol: String,
    pub execution_mode: ExecutionMode,
    pub runtime_log: Option<String>,
    pub evaluation_log: Option<String>,
    pub capture_root: String,
    pub runtime_state_dir: Option<String>,
    pub execution_state_dir: Option<String>,
    pub control_address: Option<String>,
    pub capabilities: Capabilities,
    #[serde(default)]
    pub monitoring: crate::monitoring::Monitoring,
}

/// 一个 run 只选择一个经济入口；其余记录仅保留为原始审计。
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    #[default]
    LegacyPredictV1,
    AuxiliaryV1,
}
impl Encoding {
    pub fn accepts(self, kind: &str) -> bool {
        match self {
            Self::LegacyPredictV1 => kind == "predict_order_update",
            Self::AuxiliaryV1 => matches!(
                kind,
                "order_state" | "fill_fact" | "account_baseline" | "inventory_adjustment"
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum FillStage {
    Provisional,
    Confirmed,
    Failed,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct OrderFact {
    pub market_id: String,
    pub client_order_id: String,
    pub status: String,
    pub cumulative_net_quantity_wei: Option<String>,
    pub reported_quantity: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct FillFact {
    pub schema_version: u32,
    pub identity: MarketKey,
    pub run: RunIdentity,
    pub client_order_id: String,
    pub order_hash: String,
    pub settlement_id: String,
    pub revision: u64,
    pub stage: FillStage,
    pub outcome: String,
    pub side: String,
    pub gross_quantity_wei: String,
    pub net_quantity_wei: String,
    /// 正数支出/收入，方向由 side 给出；份额费不再扣现金。
    pub cash_wei: String,
    pub fee_wei: String,
    pub fee_asset: String,
    pub fee_estimated: bool,
    pub is_maker: Option<bool>,
    pub economic_at_ns: Option<i64>,
    pub confirmed_at_ns: Option<i64>,
}
impl FillFact {
    pub fn key(&self) -> String {
        format!(
            "{}:{}:{}:{}",
            self.identity.key(),
            self.run.instance_id,
            self.order_hash,
            self.settlement_id
        )
    }
}
impl Validate for FillFact {
    fn validate(&self) -> Result<()> {
        version(self.schema_version)?;
        self.identity.validate()?;
        for field in [
            &self.run.instance_id,
            &self.run.run_id,
            &self.client_order_id,
            &self.order_hash,
            &self.settlement_id,
        ] {
            non_empty(field, "fill_identity")?;
        }
        for field in [
            &self.gross_quantity_wei,
            &self.net_quantity_wei,
            &self.cash_wei,
            &self.fee_wei,
        ] {
            decimal_integer(field, false)?;
        }
        if self.revision == 0
            || !matches!(self.side.as_str(), "BUY" | "SELL")
            || !matches!(self.outcome.as_str(), "YES" | "NO")
            || !matches!(self.fee_asset.as_str(), "shares" | "collateral")
        {
            return Err(ContractError::invalid(
                "fill",
                "成交方向、阶段或费用资产不合法",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct AccountFact {
    pub schema_version: u32,
    pub run: RunIdentity,
    pub venue: Venue,
    pub sequence: u64,
    pub coverage: Vec<String>,
    pub positions_wei: BTreeMap<String, String>,
    pub collateral_wei: Option<String>,
    pub observed_at_ns: i64,
    pub cost_basis_known: bool,
    #[serde(default)]
    pub accounted_fills: BTreeMap<String, FillFact>,
}

pub fn decimal_integer(value: &str, signed: bool) -> Result<()> {
    let digits = if signed {
        value.strip_prefix('-').unwrap_or(value)
    } else {
        value
    };
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
    {
        return Err(ContractError::invalid(
            "quantity_wei",
            "必须是规范十进制整数字符串",
        ));
    }
    Ok(())
}
fn version(value: u32) -> Result<()> {
    if value != VERSION {
        return Err(ContractError::invalid("auxiliary_version", "不支持的版本"));
    }
    Ok(())
}

/// 旧格式只能恢复订单状态；缺少逐笔经济事实时保持缺失。
pub fn decode_order(record: &Value, encoding: Encoding) -> Result<Option<OrderFact>> {
    let kind = record["kind"].as_str().unwrap_or("");
    if !encoding.accepts(kind) {
        return Ok(None);
    }
    let data = record.get("data").unwrap_or(record);
    if kind == "order_state" {
        return Ok(Some(serde_json::from_value(data.clone())?));
    }
    let outer = data;
    let data = data
        .get("update")
        .or_else(|| data.get("event"))
        .unwrap_or(data);
    let Some(id) = data["client_order_id"].as_str() else {
        return Ok(None);
    };
    let status = outer["order_state"]
        .as_str()
        .or_else(|| data["status"].as_str())
        .or_else(|| data["type"].as_str())
        .unwrap_or("UNKNOWN");
    Ok(Some(OrderFact {
        market_id: data["market_id"]
            .as_str()
            .or_else(|| outer["intent"]["market_id"].as_str())
            .unwrap_or("")
            .into(),
        client_order_id: id.into(),
        status: status.into(),
        cumulative_net_quantity_wei: None,
        reported_quantity: data
            .get("filled_quantity")
            .filter(|v| !v.is_null())
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| v.to_string())
            }),
    }))
}
