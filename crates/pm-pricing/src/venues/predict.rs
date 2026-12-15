use anyhow::{Result, ensure};
use pm_contracts::{OraclePriceEvent, PriceToBeat, PriceToBeatKey, Validate};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

pub fn accepts_oracle(event: &OraclePriceEvent, symbol: &str) -> bool {
    crate::pricing_input::oracle_matches("btcusdt", symbol)
        && event.envelope.source == "predict_public"
        && event.envelope.stream == "chainlink"
        && event.symbol == "btcusdt"
}

type Samples = BTreeMap<i64, Option<(f64, i64)>>;
#[derive(Clone, Default)]
pub struct Baseline {
    samples: Arc<Mutex<Samples>>,
}
impl Baseline {
    pub fn conflicted(&self, start_ns: i64) -> bool {
        self.samples.lock().unwrap().get(&start_ns) == Some(&None)
    }
    pub fn observe(&self, event: &OraclePriceEvent) -> Result<()> {
        event.validate()?;
        ensure!(accepts_oracle(event, "btc"), "wrong Predict baseline feed");
        let ts = event.envelope.ts_event_ns;
        ensure!(
            ts % 1_000_000_000 == 0,
            "Predict publishTime must be a whole second"
        );
        let mut samples = self.samples.lock().unwrap();
        match samples.entry(ts) {
            std::collections::btree_map::Entry::Vacant(e) => {
                e.insert(Some((event.price, event.envelope.ts_init_ns)));
            }
            std::collections::btree_map::Entry::Occupied(mut e) => {
                if e.get().is_some_and(|(p, _)| p != event.price) {
                    e.insert(None);
                }
            }
        }
        while samples.len() > 1800 {
            samples.pop_first();
        }
        Ok(())
    }
    pub fn candidate(&self, key: &PriceToBeatKey) -> Result<PriceToBeat> {
        key.validate()?;
        ensure!(
            key.venue == "predict" && key.expiry_ns - key.start_ns == 300_000_000_000,
            "unsupported Predict baseline key"
        );
        let (price, received) = self
            .samples
            .lock()
            .unwrap()
            .get(&key.start_ns)
            .copied()
            .flatten()
            .ok_or_else(|| anyhow::anyhow!("opening_publish_time_missing_or_conflicting"))?;
        let value = PriceToBeat {
            key: key.clone(),
            price,
            source: "predict_public:chainlink:1:BTCUSDT".into(),
            observed_ns: Some(key.start_ns),
            received_ns: Some(received),
        };
        value.validate_for(key)?;
        Ok(value)
    }
}
