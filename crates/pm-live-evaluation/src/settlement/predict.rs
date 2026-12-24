use super::*;
use alloy_primitives::{Address, B256, U256};
use pm_contracts::{
    Validate,
    auxiliary::{MarketDefinition, MarketKey, Venue, predict_conditional_tokens},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub api_url: String,
    /// 旧配置读取兼容；评价标签不再调用 RPC 或等待确认块。
    pub rpc_url: Option<String>,
    pub api_key_env: Option<String>,
    pub confirmations: u64,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            api_url: "https://api.d.predict.fun/v1".into(),
            rpc_url: None,
            api_key_env: Some("PREDICT_API_KEY".into()),
            confirmations: 12,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Evidence {
    pub schema_version: u32,
    pub identity: MarketKey,
    pub metadata_url: String,
    pub metadata_sha256: String,
    pub metadata: Value,
    pub chain_id: u64,
    pub contract: String,
    pub condition_id: String,
    pub tokens: [String; 2],
    pub index_sets: [u8; 2],
    pub block_number: u64,
    pub block_hash: String,
    pub head_number: u64,
    pub block_timestamp: u64,
    pub confirmations: u64,
    pub payout_numerators: [String; 2],
    pub payout_denominator: String,
    pub retrieved_at_ns: i64,
}
impl Evidence {
    pub fn validate(&self, definition: &MarketDefinition, settlement: &Settlement) -> Result<()> {
        definition.validate()?;
        ensure!(
            self.schema_version == 1
                && self.identity == definition.identity
                && self.chain_id == definition.chain_id
                && self.index_sets == [1, 2],
            "Predict payout证据身份冲突"
        );
        let (contract, condition, tokens) = verify_metadata(definition, &self.metadata)?;
        ensure!(
            self.contract.parse::<Address>()? == contract
                && self.condition_id.parse::<B256>()? == condition
                && self.tokens == tokens.map(|t| t.to_string()),
            "Predict payout元数据冲突"
        );
        ensure!(
            self.metadata_sha256 == pm_evaluation::storage::fingerprint(&self.metadata)?
                && self.metadata["status"] == "RESOLVED",
            "Predict payout元数据摘要无效"
        );
        ensure!(
            self.block_hash.parse::<B256>()? != B256::ZERO
                && self.confirmations > 0
                && self
                    .head_number
                    .checked_sub(self.block_number)
                    .is_some_and(|n| n >= self.confirmations)
                && self.block_timestamp as u128 * 1_000_000_000 >= definition.expiry_ns as u128,
            "Predict payout块证据无效"
        );
        let n = [
            U256::from_str_radix(&self.payout_numerators[0], 10)?,
            U256::from_str_radix(&self.payout_numerators[1], 10)?,
        ];
        ensure!(
            payout(n, U256::from_str_radix(&self.payout_denominator, 10)?)?
                == Some(settlement.yes_value)
                && settlement.finalised
                && settlement.source
                    == format!(
                        "predict_payout_v1:{}",
                        pm_evaluation::storage::fingerprint(self)?
                    ),
            "Predict payout结果或摘要不匹配"
        );
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct RateLimited(pub u64);
impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Predict HTTP 429")
    }
}
impl std::error::Error for RateLimited {}

pub fn payout(numerators: [U256; 2], denominator: U256) -> Result<Option<f64>> {
    if denominator == U256::ZERO {
        return Ok(None);
    }
    ensure!(
        numerators[0].checked_add(numerators[1]) == Some(denominator),
        "Predict payout总和无效"
    );
    if numerators[0] == denominator {
        Ok(Some(1.0))
    } else if numerators[0] == U256::ZERO {
        Ok(Some(0.0))
    } else if numerators[0] == numerators[1] {
        Ok(Some(0.5))
    } else {
        anyhow::bail!("Predict不支持的收益规则")
    }
}

pub fn verify_metadata(
    definition: &MarketDefinition,
    metadata: &Value,
) -> Result<(Address, B256, [U256; 2])> {
    definition.validate()?;
    ensure!(
        definition.product_revision == "chainlink_point_tie_half_v1"
            && definition.identity.product == "btc-5m"
            && metadata["categorySlug"].as_str() == Some(&definition.slug)
            && metadata["marketVariant"] == "CRYPTO_UP_DOWN"
            && metadata["variantData"]["priceFeedProvider"] == "CHAINLINK"
            && metadata["variantData"]["priceFeedSymbol"] == "BTCUSDT",
        "Predict产品/结算规则身份冲突"
    );
    ensure!(
        definition.identity.venue == Venue::Predict
            && definition.identity.network == definition.chain_id.to_string(),
        "Predict结算网络身份冲突"
    );
    let id = metadata["id"]
        .as_u64()
        .map(|n| n.to_string())
        .or_else(|| metadata["id"].as_str().map(str::to_owned));
    ensure!(
        id.as_deref() == Some(&definition.identity.native_market_id),
        "Predict结算市场身份冲突"
    );
    let neg = metadata["isNegRisk"]
        .as_bool()
        .context("Predict缺少风险类型")?;
    let yield_bearing = metadata["isYieldBearing"]
        .as_bool()
        .context("Predict缺少抵押类型")?;
    let contract: Address =
        predict_conditional_tokens(definition.chain_id, neg, yield_bearing)?.parse()?;
    ensure!(
        definition.conditional_tokens.parse::<Address>()? == contract,
        "Predict条件合约身份冲突"
    );
    let condition: B256 = metadata["conditionId"]
        .as_str()
        .context("Predict缺少conditionId")?
        .parse()?;
    ensure!(
        condition != B256::ZERO
            && definition
                .condition_id
                .as_ref()
                .is_none_or(|id| id.parse::<B256>().ok() == Some(condition)),
        "Predict condition身份冲突"
    );
    let rows = metadata["outcomes"].as_array().context("Predict结果缺失")?;
    ensure!(rows.len() == 2, "Predict不是双侧市场");
    let mut tokens = [U256::ZERO; 2];
    for (i, outcome) in definition.outcomes.iter().enumerate() {
        let selected = rows
            .iter()
            .filter(|row| row["indexSet"].as_u64() == Some(outcome.index_set as u64))
            .collect::<Vec<_>>();
        ensure!(selected.len() == 1, "Predict indexSet重复或缺失");
        tokens[i] = U256::from_str_radix(
            selected[0]["onChainId"]
                .as_str()
                .context("Predict缺少链上token")?,
            10,
        )?;
        ensure!(
            tokens[i] != U256::ZERO
                && outcome
                    .token_id
                    .as_ref()
                    .is_none_or(|id| U256::from_str_radix(id, 10).ok() == Some(tokens[i])),
            "Predict token身份冲突"
        );
    }
    ensure!(tokens[0] != tokens[1], "Predict双侧token相同");
    Ok((contract, condition, tokens))
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExchangeEvidence {
    pub schema_version: u32,
    pub identity: MarketKey,
    pub metadata_url: String,
    pub metadata: Value,
    pub retrieved_at_ns: i64,
}
impl ExchangeEvidence {
    pub fn validate(&self, definition: &MarketDefinition, settlement: &Settlement) -> Result<()> {
        ensure!(
            self.schema_version == 1
                && self.identity == definition.identity
                && self.retrieved_at_ns >= definition.expiry_ns,
            "Predict链下结算证据身份或时间冲突"
        );
        ensure!(
            exchange_payout(definition, &self.metadata)? == Some(settlement.yes_value)
                && settlement.finalised
                && settlement.source
                    == format!(
                        "predict_exchange_v1:{}",
                        pm_evaluation::storage::fingerprint(self)?
                    ),
            "Predict链下结算结果或摘要不匹配"
        );
        Ok(())
    }
}

pub fn exchange_payout(definition: &MarketDefinition, metadata: &Value) -> Result<Option<f64>> {
    verify_metadata(definition, metadata)?;
    if metadata["status"] != "RESOLVED" {
        return Ok(None);
    }
    let rows = metadata["outcomes"].as_array().context("Predict结果缺失")?;
    let status = |index| {
        rows.iter()
            .find(|r| r["indexSet"] == index)
            .and_then(|r| r["status"].as_str())
    };
    let winner = match (status(1), status(2)) {
        (Some("WON"), Some("LOST")) => 1,
        (Some("LOST"), Some("WON")) => 2,
        (None, None) => metadata["resolution"]["indexSet"]
            .as_u64()
            .filter(|i| matches!(i, 1 | 2))
            .context("predict_exchange_payout_unavailable")?,
        _ => anyhow::bail!("predict_exchange_payout_unavailable: 最终结果缺失、冲突或尚不支持"),
    };
    if !metadata["resolution"].is_null() {
        ensure!(
            metadata["resolution"]["indexSet"].as_u64() == Some(winner),
            "Predict链下最终结果冲突"
        );
    }
    Ok(Some(if winner == 1 { 1.0 } else { 0.0 }))
}

pub(super) fn fetch(
    client: &reqwest::blocking::Client,
    config: &Config,
    market: &Market,
    now: i64,
) -> Result<Option<(Settlement, ExchangeEvidence)>> {
    let definition = market
        .definition
        .as_ref()
        .context("Predict缺少明确市场定义")?;
    if now < definition.expiry_ns {
        return Ok(None);
    }
    let metadata_url = format!(
        "{}/markets/{}",
        config.api_url.trim_end_matches('/'),
        definition.identity.native_market_id
    );
    let mut request = client.get(&metadata_url);
    if let Some(name) = &config.api_key_env
        && let Ok(key) = std::env::var(name)
        && !key.is_empty()
    {
        request = request.header("x-api-key", key);
    }
    let response = request
        .send()
        .map_err(|e| anyhow::anyhow!("Predict元数据传输失败: {}", e.without_url()))?;
    if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
        let retry = response
            .headers()
            .get("retry-after")
            .and_then(|s| s.to_str().ok())
            .and_then(|s| s.parse().ok())
            .unwrap_or(60);
        return Err(RateLimited(retry).into());
    }
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        anyhow::bail!("official_market_not_found");
    }
    ensure!(
        response.status().is_success(),
        "Predict元数据HTTP {}",
        response.status()
    );
    let payload: Value = response.json()?;
    ensure!(payload["success"] == true, "Predict元数据请求失败");
    let metadata = &payload["data"];
    verify_metadata(definition, metadata)?;
    if metadata["status"] != "RESOLVED" {
        return Ok(None);
    }
    let Some(yes_value) = exchange_payout(definition, metadata)? else {
        return Ok(None);
    };
    let evidence = ExchangeEvidence {
        schema_version: 1,
        identity: definition.identity.clone(),
        metadata_url,
        metadata: metadata.clone(),
        retrieved_at_ns: now,
    };
    let source = format!(
        "predict_exchange_v1:{}",
        pm_evaluation::storage::fingerprint(&evidence)?
    );
    Ok(Some((
        Settlement {
            revision: now as u64,
            confirmed_at_ns: now,
            yes_value,
            finalised: true,
            source,
        },
        evidence,
    )))
}
