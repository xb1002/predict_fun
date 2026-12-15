use crate::{
    ContractError, Result, Validate,
    validation::{non_empty, positive},
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriceToBeatKey {
    pub venue: String,
    pub market_id: String,
    pub start_ns: i64,
    pub expiry_ns: i64,
}

impl Validate for PriceToBeatKey {
    fn validate(&self) -> Result<()> {
        non_empty(&self.venue, "venue")?;
        non_empty(&self.market_id, "market_id")?;
        if self.start_ns < 0 || self.expiry_ns <= self.start_ns {
            return Err(ContractError::invalid("expiry_ns", "市场区间无效"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriceToBeat {
    pub key: PriceToBeatKey,
    pub price: f64,
    pub source: String,
    pub observed_ns: Option<i64>,
    pub received_ns: Option<i64>,
}

impl PriceToBeat {
    pub fn validate_for(&self, key: &PriceToBeatKey) -> Result<()> {
        self.validate()?;
        if &self.key != key {
            return Err(ContractError::invalid("key", "基准与市场身份不匹配"));
        }
        Ok(())
    }
}

impl Validate for PriceToBeat {
    fn validate(&self) -> Result<()> {
        self.key.validate()?;
        positive(self.price, "price")?;
        non_empty(&self.source, "source")?;
        if self.observed_ns.is_some_and(|n| n < 0) || self.received_ns.is_some_and(|n| n < 0) {
            return Err(ContractError::invalid("timestamp", "时间不能为负数"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PricingPriceSample {
    pub value: f64,
    pub source_ns: i64,
    pub received_ns: i64,
    pub available_ns: i64,
}

impl Validate for PricingPriceSample {
    fn validate(&self) -> Result<()> {
        positive(self.value, "value")?;
        if self.source_ns < 0 || self.received_ns < 0 || self.available_ns < 0 {
            return Err(ContractError::invalid("timestamp", "时间不能为负数"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PricingPriceUnavailable {
    Missing,
    Stale,
    AnchorMissing,
    AnchorStale,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn baseline_rejects_bad_values_and_wrong_market_but_preserves_unknown_times() {
        let key = PriceToBeatKey {
            venue: "venue".into(),
            market_id: "market".into(),
            start_ns: 10,
            expiry_ns: 20,
        };
        let mut baseline = PriceToBeat {
            key: key.clone(),
            price: 100.0,
            source: "restored".into(),
            observed_ns: None,
            received_ns: None,
        };
        baseline.validate_for(&key).unwrap();
        assert_eq!(baseline.observed_ns, None);
        let mut other = key.clone();
        other.venue = "other".into();
        assert!(baseline.validate_for(&other).is_err());
        for price in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            baseline.price = price;
            assert!(baseline.validate().is_err());
        }
    }

    #[test]
    fn pricing_sample_validates_price_without_conflating_clocks() {
        let mut sample = PricingPriceSample {
            value: 100.0,
            source_ns: 10,
            received_ns: 12,
            available_ns: 13,
        };
        sample.validate().unwrap();
        for price in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            sample.value = price;
            assert!(sample.validate().is_err());
        }
    }
}
