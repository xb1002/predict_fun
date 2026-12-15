use anyhow::Result;
use pm_contracts::{OraclePriceEvent, PriceToBeat, PriceToBeatKey};

#[derive(Clone, Default)]
pub struct PredictPriceToBeatSource {
    baseline: pm_pricing::venues::predict::Baseline,
}
impl PredictPriceToBeatSource {
    pub fn conflicted(&self, start_ns: i64) -> bool {
        self.baseline.conflicted(start_ns)
    }
    pub fn observe(&self, event: &OraclePriceEvent) -> Result<()> {
        self.baseline.observe(event)?;
        if self.baseline.conflicted(event.envelope.ts_event_ns) {
            tracing::error!(
                publish_time_ns = event.envelope.ts_event_ns,
                "conflicting Predict Chainlink sample; baseline unavailable"
            );
        }
        Ok(())
    }
}
impl crate::price_to_beat::PriceToBeatSource for PredictPriceToBeatSource {
    async fn candidate(&self, key: &PriceToBeatKey) -> Result<PriceToBeat> {
        self.baseline.candidate(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::price_to_beat::{PriceToBeatManager, PriceToBeatSource, PriceToBeatState};
    use pm_market_data::sources::predict::{Message, parse_message};
    fn event(price: f64) -> OraclePriceEvent {
        let Message::Oracle(e)=parse_message(&serde_json::json!({"type":"M","topic":"chainlinkAssetPriceUpdate/1","data":{"priceFeedId":1,"publishTime":1700000100,"price":price}}).to_string(),&[],"test",1_700_000_101_000_000_000).unwrap() else {panic!()};
        let pm_contracts::CanonicalEvent::OraclePrice(e) = e.event else {
            panic!()
        };
        e
    }
    #[tokio::test]
    async fn exact_local_sample_freezes_and_conflicts_never_replace_it() {
        let source = PredictPriceToBeatSource::default();
        let key = PriceToBeatKey {
            venue: "predict".into(),
            market_id: "123".into(),
            start_ns: 1_700_000_100_000_000_000,
            expiry_ns: 1_700_000_400_000_000_000,
        };
        assert!(source.candidate(&key).await.is_err());
        source.observe(&event(100.)).unwrap();
        source.observe(&event(100.)).unwrap();
        let mut manager = PriceToBeatManager::default();
        manager.begin(&key, key.start_ns).unwrap();
        manager
            .confirm(
                &key,
                source.candidate(&key).await.unwrap(),
                key.start_ns + 2_000_000_000,
            )
            .unwrap();
        source.observe(&event(101.)).unwrap();
        assert!(source.candidate(&key).await.is_err());
        let PriceToBeatState::Confirmed(value) = manager.state(&key) else {
            panic!()
        };
        assert_eq!(value.price, 100.);
        let mut other = key.clone();
        other.start_ns += 1_000_000_000;
        other.expiry_ns += 1_000_000_000;
        assert!(source.candidate(&other).await.is_err());
        other = key;
        other.venue = "other".into();
        assert!(source.candidate(&other).await.is_err());
    }
}
