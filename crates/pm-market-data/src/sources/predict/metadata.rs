use crate::{Error, Result, ensure};
use reqwest::{Client, header::HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

// REST 使用 Chainlink stream hash；公开 WSS 对应 chainlinkAssetPriceUpdate/1。
const BTC_CHAINLINK_STREAM: &str =
    "0x0003ef42b4d20a19409a187c39670a6f5be7ce17fc78c290d25eb45bbf769d37";

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct PredictMarket {
    pub slug: String,
    pub market_id: String,
    pub category_id: String,
    pub start_ns: i64,
    pub expiry_ns: i64,
    pub yes_id: String,
    pub no_id: String,
    pub price_feed_id: u64,
    pub symbol: String,
    pub decimal_precision: u32,
    pub trading_enabled: bool,
    #[serde(default)]
    pub condition_id: Option<String>,
    #[serde(default)]
    pub yes_token_id: Option<String>,
    #[serde(default)]
    pub no_token_id: Option<String>,
    #[serde(default)]
    pub fee_rate_bps: Option<u32>,
}
impl PredictMarket {
    pub fn active_at(&self, now: i64) -> bool {
        self.trading_enabled && self.start_ns <= now && now < self.expiry_ns
    }
    pub fn tick_size(&self) -> f64 {
        10_f64.powi(-(self.decimal_precision as i32))
    }
}
fn invalid(message: &str) -> Error {
    Error::Invalid(format!("Predict metadata: {message}"))
}
fn string(v: &Value, key: &str) -> Result<String> {
    v[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| invalid(key))
}
fn time(v: &Value, key: &str) -> Result<i64> {
    chrono::DateTime::parse_from_rfc3339(&string(v, key)?)
        .map_err(|_| invalid(key))?
        .timestamp_nanos_opt()
        .ok_or_else(|| invalid(key))
}
fn numeric_id(v: &Value, key: &str) -> Result<String> {
    v[key]
        .as_u64()
        .filter(|id| *id > 0)
        .map(|id| id.to_string())
        .ok_or_else(|| invalid(key))
}
fn validate_feed(value: &Value) -> Result<()> {
    let mut found = false;
    for feed in [
        &value["variantDetails"]["upDown"],
        &value["variantDetails"]["crypto"],
        &value["variantData"],
    ] {
        if feed.is_null() {
            continue;
        }
        ensure(
            feed["priceFeedProvider"] == "CHAINLINK"
                && feed["priceFeedSymbol"] == "BTCUSDT"
                && feed["priceFeedId"] == BTC_CHAINLINK_STREAM,
            "unsupported or conflicting Predict feed/provider",
        )?;
        found = true;
    }
    ensure(found, "Predict feed metadata missing")
}
fn token(outcome: &Value) -> Result<String> {
    let token = string(outcome, "onChainId")?;
    const MAX_TOKEN: &str =
        "115792089237316195423570985008687907853269984665640564039457584007913129639935";
    ensure(
        (token.len() < MAX_TOKEN.len()
            || (token.len() == MAX_TOKEN.len() && token.as_str() <= MAX_TOKEN))
            && token.bytes().all(|b| b.is_ascii_digit())
            && !token.starts_with('0'),
        "invalid Predict outcome token",
    )?;
    Ok(token)
}
fn verified_settlement_rule(rule: &str) -> bool {
    let btc_source = rule.split_whitespace().any(|word| {
        matches!(
            word.trim_end_matches('.'),
            "btc-usdt-topofbook-datalink"
                | "https://data.chain.link/streams/btc-usdt-topofbook-datalink"
                | "https://data.chain.link/streams/btc-usdt-topofbook-streams"
        )
    });
    btc_source
        && rule.contains("exactly equal")
        && rule.contains("50-50")
        && rule.contains("greater than")
        && rule.contains("lower than")
}

/// 仅转换官方 category 响应；startPrice/endPrice 不进入发现结果。
pub fn parse_category_response(response: &Value, slug: &str) -> Result<PredictMarket> {
    ensure(
        response["success"] == true,
        "Predict category request unsuccessful",
    )?;
    let category = &response["data"];
    ensure(
        category["slug"] == slug
            && category["marketVariant"] == "CRYPTO_UP_DOWN"
            && category["resolutionProvider"] == "CHAINLINK"
            && category["isNegRisk"] == false
            && category["isYieldBearing"] == false,
        "unsupported Predict product",
    )?;
    let rule = string(category, "description")?;
    ensure(
        verified_settlement_rule(&rule),
        "unverified Predict settlement rule",
    )?;
    validate_feed(category)?;
    let markets = category["markets"]
        .as_array()
        .filter(|a| a.len() == 1)
        .ok_or_else(|| invalid("exactly one Predict market required"))?;
    let market = &markets[0];
    let id = numeric_id(market, "id")?;
    ensure(
        market["categorySlug"] == slug
            && market["marketVariant"] == "CRYPTO_UP_DOWN"
            && market["isNegRisk"] == false
            && market["isYieldBearing"] == false,
        "market/category mismatch",
    )?;
    validate_feed(market)?;
    let outcomes = market["outcomes"]
        .as_array()
        .filter(|a| a.len() == 2)
        .ok_or_else(|| invalid("binary outcomes required"))?;
    let yes = outcomes
        .iter()
        .find(|o| o["indexSet"] == 1 && o["name"] == "Up")
        .ok_or_else(|| invalid("Up mapping"))?;
    let no = outcomes
        .iter()
        .find(|o| o["indexSet"] == 2 && o["name"] == "Down")
        .ok_or_else(|| invalid("Down mapping"))?;
    let yes_token = token(yes)?;
    let no_token = token(no)?;
    ensure(yes_token != no_token, "duplicate Predict outcome token")?;
    let precision = market["decimalPrecision"]
        .as_u64()
        .filter(|p| (1..=4).contains(p))
        .ok_or_else(|| invalid("decimalPrecision"))? as u32;
    let start_ns = time(category, "startsAt")?;
    let expiry_ns = time(category, "endsAt")?;
    ensure(
        expiry_ns.checked_sub(start_ns) == Some(300_000_000_000),
        "only verified BTC 5m product supported",
    )?;
    ensure(
        slug.strip_prefix("btc-updown-5m-")
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|s| *s >= 0 && *s % 300 == 0)
            .and_then(|s| s.checked_mul(1_000_000_000))
            == Some(start_ns),
        "candidate time mismatch",
    )?;
    let status = string(category, "status")?;
    ensure(
        matches!(status.as_str(), "OPEN" | "RESOLVED" | "REMOVED"),
        "unknown category status",
    )?;
    let trading_status = string(market, "tradingStatus")?;
    ensure(
        matches!(
            trading_status.as_str(),
            "OPEN" | "MATCHING_NOT_ENABLED" | "CANCEL_ONLY" | "CLOSED"
        ),
        "unknown Predict trading status",
    )?;
    let market_status = string(market, "status")?;
    ensure(
        matches!(
            market_status.as_str(),
            "REGISTERED"
                | "PRICE_PROPOSED"
                | "PRICE_DISPUTED"
                | "PAUSED"
                | "UNPAUSED"
                | "RESOLVED"
                | "REMOVED"
        ),
        "unknown Predict market status",
    )?;
    let condition = string(market, "conditionId")?;
    ensure(
        condition.len() == 66
            && condition.starts_with("0x")
            && condition[2..].bytes().all(|b| b.is_ascii_hexdigit())
            && condition[2..].bytes().any(|b| b != b'0'),
        "invalid Predict condition ID",
    )?;
    let fee = market["feeRateBps"]
        .as_u64()
        .filter(|v| *v <= 10_000)
        .ok_or_else(|| invalid("feeRateBps"))? as u32;
    Ok(PredictMarket {
        slug: slug.into(),
        market_id: id.clone(),
        category_id: numeric_id(category, "id")?,
        start_ns,
        expiry_ns,
        // REST 不提供网页内部 outcome ID，行情身份与链上 token 身份分别保存。
        yes_id: format!("predict-{id}-yes"),
        no_id: format!("predict-{id}-no"),
        price_feed_id: 1,
        symbol: "btcusdt".into(),
        decimal_precision: precision,
        trading_enabled: status == "OPEN"
            && trading_status == "OPEN"
            && matches!(market_status.as_str(), "REGISTERED" | "UNPAUSED"),
        condition_id: Some(condition),
        yes_token_id: Some(yes_token),
        no_token_id: Some(no_token),
        fee_rate_bps: Some(fee),
    })
}

pub struct Discovery {
    client: Client,
    base: String,
    api_key: HeaderValue,
}
impl Discovery {
    pub fn new(base: &str, api_key: &str) -> Result<Self> {
        ensure(
            !api_key.trim().is_empty(),
            "Predict discovery API key is missing",
        )?;
        let mut api_key = HeaderValue::from_str(api_key)
            .map_err(|_| invalid("invalid discovery API key header"))?;
        api_key.set_sensitive(true);
        Ok(Self {
            client: Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            base: base.trim_end_matches('/').into(),
            api_key,
        })
    }
    pub async fn discover(&self, now: i64) -> Result<Vec<PredictMarket>> {
        let start = now.div_euclid(300_000_000_000) * 300;
        let mut markets = Vec::new();
        for second in [start, start + 300] {
            let slug = format!("btc-updown-5m-{second}");
            let response = self
                .client
                .get(format!("{}/categories/{slug}", self.base))
                .header("x-api-key", self.api_key.clone())
                .send()
                .await
                .map_err(|_| invalid("category transport error"))?;
            ensure(
                response.status().is_success(),
                format!(
                    "Predict category request failed: HTTP {}",
                    response.status().as_u16()
                ),
            )?;
            let response: Value = response
                .json()
                .await
                .map_err(|_| invalid("category response JSON invalid"))?;
            let market = parse_category_response(&response, &slug)?;
            markets.push(market);
        }
        Ok(markets)
    }
}

#[test]
fn verifies_chainlink_btc_settlement_links_and_payout() {
    let rule = "greater than lower than exactly equal 50-50\r\n\
                https://data.chain.link/streams/btc-usdt-topofbook-streams.";
    assert!(verified_settlement_rule(rule));
    assert!(verified_settlement_rule(
        &rule.replace("-streams", "-datalink")
    ));
    for changed in [
        rule.replace("data.chain.link", "example.org"),
        rule.replace("btc-usdt", "eth-usdt"),
        rule.replace("-streams", "-streams-other"),
        rule.replace("50-50", "100-0"),
    ] {
        assert!(!verified_settlement_rule(&changed));
    }
}
