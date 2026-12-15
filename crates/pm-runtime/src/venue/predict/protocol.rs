use super::execution_config::{PredictExecutionConfig, PredictExecutionSecrets};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SDK_VERSION: &str = "1.3.8";
pub const SDK_COMMIT: &str = "5ff2b4a1c54cbbeb0fd661e17246cd12a9af8486";

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ProtocolProbe {
    pub chain_id: u64,
    pub market_count: usize,
    pub sdk_version: String,
}

pub fn validate_market_capabilities(response: &Value) -> Result<usize> {
    ensure!(response["success"] == true, "Predict market probe failed");
    let markets = response["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("Predict markets schema changed"))?;
    ensure!(
        !markets.is_empty(),
        "Predict markets probe returned no markets"
    );
    for market in markets {
        ensure!(
            market["id"].is_u64()
                && market["feeRateBps"]
                    .as_u64()
                    .is_some_and(|fee| fee <= 10_000)
                && market["isNegRisk"].is_boolean()
                && market["isYieldBearing"].is_boolean()
                && market["decimalPrecision"]
                    .as_u64()
                    .is_some_and(|p| (1..=4).contains(&p)),
            "Predict execution market metadata missing or invalid"
        );
        let outcomes = market["outcomes"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("Predict outcomes schema changed"))?;
        ensure!(
            outcomes.len() == 2
                && outcomes.iter().all(|o| o["onChainId"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty() && id.bytes().all(|c| c.is_ascii_digit()))),
            "Predict outcome token metadata missing"
        );
    }
    Ok(markets.len())
}

pub async fn probe(
    config: &PredictExecutionConfig,
    secrets: &PredictExecutionSecrets,
) -> Result<ProtocolProbe> {
    config.validate()?;
    crate::initialize_tls();
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()?;
    let rpc = client
        .post(&secrets.rpc_url)
        .json(&serde_json::json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}))
        .send()
        .await
        .map_err(|_| anyhow::anyhow!("Predict RPC probe transport failure"))?;
    ensure!(rpc.status().is_success(), "Predict RPC probe HTTP failure");
    let rpc: Value = rpc
        .json()
        .await
        .map_err(|_| anyhow::anyhow!("Predict RPC probe schema failure"))?;
    let actual = rpc["result"]
        .as_str()
        .and_then(|id| id.strip_prefix("0x"))
        .and_then(|id| u64::from_str_radix(id, 16).ok());
    ensure!(
        actual == config.chain_id,
        "Predict RPC chainId does not match configured network"
    );
    let base = config
        .api_base_url
        .as_deref()
        .expect("validated API URL")
        .trim_end_matches('/');
    let mut request = client
        .get(format!("{base}/v1/markets"))
        .query(&[("first", "1")]);
    if let Some(api_key) = &secrets.api_key {
        request = request.header("x-api-key", api_key);
    }
    let response = request
        .send()
        .await
        .map_err(|_| anyhow::anyhow!("Predict market probe transport failure"))?;
    ensure!(
        response.status().is_success(),
        "Predict market probe HTTP {}",
        response.status().as_u16()
    );
    let response: Value = response
        .json()
        .await
        .map_err(|_| anyhow::anyhow!("Predict market probe schema failure"))?;
    Ok(ProtocolProbe {
        chain_id: actual.expect("validated RPC chainId"),
        market_count: validate_market_capabilities(&response)?,
        sdk_version: SDK_VERSION.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_market_and_error_fixtures_fail_closed() {
        let mut market: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/predict/execution-market.json"
        ))
        .unwrap();
        assert_eq!(validate_market_capabilities(&market).unwrap(), 1);
        market["data"][0]
            .as_object_mut()
            .unwrap()
            .remove("isYieldBearing");
        assert!(validate_market_capabilities(&market).is_err());
        let error: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/predict/unauthorized.json"
        ))
        .unwrap();
        assert!(validate_market_capabilities(&error).is_err());
    }
}
