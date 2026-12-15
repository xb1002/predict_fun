pub mod predict;

use anyhow::{Result, ensure};

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    #[default]
    Predict,
}

impl Venue {
    pub fn name(self) -> &'static str {
        match self {
            Self::Predict => "predict",
        }
    }

    pub fn accepts_oracle(self, event: &pm_contracts::OraclePriceEvent, symbol: &str) -> bool {
        match self {
            Self::Predict => predict::accepts_oracle(event, symbol),
        }
    }
    pub fn validate_settlement(self, yes: f64, no: f64) -> Result<()> {
        ensure!(
            matches!((yes, no), (1.0, 0.0) | (0.0, 1.0))
                || self == Self::Predict && yes == 0.5 && no == 0.5,
            "invalid venue settlement payoffs"
        );
        Ok(())
    }
}
