use crate::{price_to_beat::PriceToBeatManager, venues::Venue};
use anyhow::{Result, ensure};
use pm_contracts::{PriceToBeat, PriceToBeatKey};
use serde::{Deserialize, Serialize};

/// 冻结基准的价格与确认时间必须一同录制，回放不假定它在开盘时已知。
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BaselineConfirmation {
    pub value: PriceToBeat,
    pub confirmed_ns: i64,
}
impl BaselineConfirmation {
    pub fn validate(&self, venue: Venue, key: &PriceToBeatKey) -> Result<()> {
        self.value.validate_for(key)?;
        ensure!(
            key.venue.eq_ignore_ascii_case(venue.name()),
            "baseline venue mismatch"
        );
        ensure!(
            self.confirmed_ns >= key.start_ns && self.confirmed_ns < key.expiry_ns,
            "baseline confirmation outside market"
        );
        ensure!(
            self.value
                .received_ns
                .is_none_or(|t| t <= self.confirmed_ns),
            "baseline received after confirmation"
        );
        if venue == Venue::Predict {
            ensure!(
                self.value.source == "predict_public:chainlink:1:BTCUSDT"
                    && self.value.observed_ns == Some(key.start_ns)
                    && self.value.received_ns.is_some(),
                "Predict baseline lacks exact opening evidence"
            );
        }
        Ok(())
    }
    pub fn apply(&self, manager: &mut PriceToBeatManager, now: i64) -> Result<bool> {
        if now < self.confirmed_ns {
            return Ok(false);
        }
        let key = &self.value.key;
        if manager.begin(key, now)? {
            manager.confirm(key, self.value.clone(), now)?;
        }
        Ok(matches!(
            manager.state(key),
            crate::price_to_beat::PriceToBeatState::Confirmed(_)
        ))
    }
}
