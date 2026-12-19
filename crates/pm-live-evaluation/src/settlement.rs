use crate::{
    Result,
    ingest::{Store, decode_pricing_market},
};
use anyhow::{Context, ensure};
use pm_evaluation::samples::{Market, Settlement};
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};
pub mod predict;

#[derive(Default, Debug)]
pub struct BatchResult {
    pub labels: BTreeMap<String, Settlement>,
    pub errors: BTreeMap<String, String>,
    pub retry_after_seconds: Option<u64>,
    pub retry_after_by_market: BTreeMap<String, u64>,
    pub evidence: BTreeMap<String, predict::Evidence>,
    pub exchange_evidence: BTreeMap<String, predict::ExchangeEvidence>,
}

pub struct Resolver {
    client: reqwest::blocking::Client,
    predict: predict::Config,
}
impl Resolver {
    pub fn new() -> Result<Self> {
        let client = reqwest::blocking::Client::builder()
            .user_agent("Mozilla/5.0 (compatible; pm-model-evaluation/0.1)")
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            client,
            predict: predict::Config::default(),
        })
    }
    pub fn with_predict(mut self, config: predict::Config) -> Result<Self> {
        self.predict = config;
        Ok(self)
    }
    pub fn fetch_batch(&self, markets: &[Market], now_ns: i64) -> Result<BatchResult> {
        ensure!(
            !markets.is_empty() && markets.len() <= 100,
            "结算批次必须为1..100个市场"
        );
        let mut result = BatchResult::default();
        let mut seen = std::collections::BTreeSet::new();
        for market in markets {
            ensure!(seen.insert(&market.identity.slug), "批次市场身份重复");
            if market
                .definition
                .as_ref()
                .is_none_or(|d| d.identity.venue != pm_contracts::auxiliary::Venue::Predict)
            {
                continue;
            }
            match predict::fetch(&self.client, &self.predict, market, now_ns) {
                Ok(Some((settlement, evidence))) => {
                    result
                        .labels
                        .insert(market.identity.slug.clone(), settlement);
                    result
                        .exchange_evidence
                        .insert(market.identity.slug.clone(), evidence);
                }
                Ok(None) => {}
                Err(error) => {
                    if let Some(retry) = error.downcast_ref::<predict::RateLimited>() {
                        result
                            .retry_after_by_market
                            .insert(market.identity.slug.clone(), retry.0);
                    }
                    result
                        .errors
                        .insert(market.identity.slug.clone(), error.to_string());
                }
            }
        }
        Ok(result)
    }
    pub fn refresh(&mut self, store: &mut Store, now_ns: i64) -> Result<Vec<String>> {
        let mut failures = vec![];
        let keys = store
            .state
            .markets
            .iter()
            .filter(|(_, m)| m.market.expiry_ns <= now_ns)
            .map(|(k, _)| k.clone())
            .collect::<Vec<_>>();
        for key in keys {
            let status = store
                .state
                .settlement_poll
                .get(&key)
                .cloned()
                .unwrap_or(Value::Null);
            if status["next_ns"].as_i64().is_some_and(|t| t > now_ns) {
                continue;
            }
            let data = decode_pricing_market(store, &store.state.markets[&key])?;
            if data.settlement.as_ref().is_some_and(|s| s.finalised)
                && now_ns.saturating_sub(data.market.expiry_ns) > 14 * 86_400_000_000_000
            {
                continue;
            }
            let slug = &data.market.identity.slug;
            let result =
                (|| -> Result<Option<Settlement>> {
                    if data.market.definition.as_ref().is_some_and(|d| {
                        d.identity.venue == pm_contracts::auxiliary::Venue::Predict
                    }) {
                        let Some((settlement, evidence)) =
                            predict::fetch(&self.client, &self.predict, &data.market, now_ns)?
                        else {
                            return Ok(None);
                        };
                        let hash = pm_evaluation::storage::fingerprint(&evidence)?;
                        pm_archive::files::atomic_write(
                            &store
                                .root
                                .join("settlement-proofs")
                                .join(format!("{hash}.json")),
                            &serde_json::to_vec(&evidence)?,
                            true,
                        )?;
                        Ok(Some(settlement))
                    } else {
                        anyhow::bail!("missing Predict market definition")
                    }
                })();
            let attempts = status["attempts"].as_u64().unwrap_or(0);
            let (seconds, attempts, error) = match result {
                Ok(Some(label)) => {
                    if data
                        .settlement
                        .as_ref()
                        .is_none_or(|old| old.yes_value != label.yes_value || !old.finalised)
                    {
                        store.record_settlement(&key, &label)?;
                    }
                    (600, 0, None)
                }
                Ok(None) => (60, 0, None),
                Err(error) => {
                    failures.push(format!("{slug}: {error}"));
                    let attempts = attempts.saturating_add(1);
                    (
                        (30u64.saturating_mul(1u64 << attempts.min(5))).min(900),
                        attempts,
                        Some(error.to_string()),
                    )
                }
            };
            store.save_settlement_poll(&key,serde_json::json!({"last_attempt_ns":now_ns,"next_ns":now_ns.saturating_add(seconds as i64*1_000_000_000),"attempts":attempts,"error":error}))?;
        }
        Ok(failures)
    }
}
