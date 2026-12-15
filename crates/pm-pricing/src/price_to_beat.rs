use anyhow::{Result, ensure};
use pm_contracts::{PriceToBeat, PriceToBeatKey, Validate};
use std::{collections::BTreeMap, future::Future};

pub trait PriceToBeatSource {
    fn candidate(&self, key: &PriceToBeatKey) -> impl Future<Output = Result<PriceToBeat>> + Send;
}

#[derive(Clone, Debug, PartialEq)]
pub enum PriceToBeatState {
    Pending,
    Resolving,
    RetryWait {
        next_request_ns: i64,
        failures: usize,
    },
    Confirmed(PriceToBeat),
    Expired,
}

#[derive(Default)]
pub struct PriceToBeatManager {
    states: BTreeMap<PriceToBeatKey, PriceToBeatState>,
    failures: BTreeMap<PriceToBeatKey, usize>,
}

impl PriceToBeatManager {
    pub fn state(&self, key: &PriceToBeatKey) -> PriceToBeatState {
        self.states
            .get(key)
            .cloned()
            .unwrap_or(PriceToBeatState::Pending)
    }

    pub fn begin(&mut self, key: &PriceToBeatKey, now: i64) -> Result<bool> {
        key.validate()?;
        if matches!(self.states.get(key), Some(PriceToBeatState::Confirmed(_))) {
            return Ok(false);
        }
        if now >= key.expiry_ns {
            self.states.insert(key.clone(), PriceToBeatState::Expired);
            return Ok(false);
        }
        if now < key.start_ns
            || matches!(
                self.states.get(key),
                Some(PriceToBeatState::Resolving | PriceToBeatState::Expired)
            )
        {
            return Ok(false);
        }
        if matches!(self.states.get(key), Some(PriceToBeatState::RetryWait { next_request_ns, .. }) if now < *next_request_ns)
        {
            return Ok(false);
        }
        self.states.insert(key.clone(), PriceToBeatState::Resolving);
        Ok(true)
    }

    pub fn failed(
        &mut self,
        key: &PriceToBeatKey,
        now: i64,
        retry_delays_ms: &[u64],
    ) -> Result<()> {
        ensure!(!retry_delays_ms.is_empty(), "基准退避序列不能为空");
        if !matches!(self.states.get(key), Some(PriceToBeatState::Resolving)) {
            return Ok(());
        }
        if now >= key.expiry_ns {
            self.states.insert(key.clone(), PriceToBeatState::Expired);
        } else {
            let failures = self.failures.entry(key.clone()).or_default();
            let delay = retry_delays_ms[(*failures).min(retry_delays_ms.len() - 1)];
            *failures += 1;
            self.states.insert(
                key.clone(),
                PriceToBeatState::RetryWait {
                    next_request_ns: now.saturating_add(
                        i64::try_from(delay.saturating_mul(1_000_000)).unwrap_or(i64::MAX),
                    ),
                    failures: *failures,
                },
            );
        }
        Ok(())
    }

    // 候选有效还不够；调用方完成市场身份与映射校验后才提交。
    pub fn confirm(&mut self, key: &PriceToBeatKey, value: PriceToBeat, now: i64) -> Result<bool> {
        value.validate_for(key)?;
        if matches!(self.states.get(key), Some(PriceToBeatState::Confirmed(_))) {
            return Ok(false);
        }
        ensure!(
            matches!(self.states.get(key), Some(PriceToBeatState::Resolving)),
            "基准没有在途解析"
        );
        if now >= key.expiry_ns {
            self.states.insert(key.clone(), PriceToBeatState::Expired);
            return Ok(false);
        }
        self.states
            .insert(key.clone(), PriceToBeatState::Confirmed(value));
        self.failures.remove(key);
        Ok(true)
    }

    pub fn seed(&mut self, value: PriceToBeat) -> Result<()> {
        value.validate()?;
        if let Some(PriceToBeatState::Confirmed(old)) = self.states.get(&value.key) {
            ensure!(old.price == value.price, "已确认基准不可覆盖");
            return Ok(());
        }
        self.states
            .insert(value.key.clone(), PriceToBeatState::Confirmed(value));
        Ok(())
    }

    pub fn retire_before(&mut self, oldest_ns: i64) {
        self.states.retain(|key, _| key.expiry_ns >= oldest_ns);
        self.failures.retain(|key, _| key.expiry_ns >= oldest_ns);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key(venue: &str, start_ns: i64) -> PriceToBeatKey {
        PriceToBeatKey {
            venue: venue.into(),
            market_id: "same-market".into(),
            start_ns,
            expiry_ns: start_ns + 10_000_000_000,
        }
    }
    fn value(key: &PriceToBeatKey, price: f64) -> PriceToBeat {
        PriceToBeat {
            key: key.clone(),
            price,
            source: "fixture".into(),
            observed_ns: None,
            received_ns: None,
        }
    }
    #[test]
    fn retry_completion_freeze_and_market_isolation() {
        let mut m = PriceToBeatManager::default();
        let k = key("first", 1_000_000_000);
        assert!(!m.begin(&k, k.start_ns - 1).unwrap());
        assert!(m.begin(&k, k.start_ns).unwrap());
        assert!(!m.begin(&k, k.start_ns + 1).unwrap());
        m.failed(&k, k.start_ns + 100, &[100, 500]).unwrap();
        assert!(!m.begin(&k, k.start_ns + 100_000_099).unwrap());
        assert!(m.begin(&k, k.start_ns + 100_000_100).unwrap());
        assert!(
            m.confirm(
                &k,
                value(&key("other", k.start_ns), 100.0),
                k.start_ns + 200_000_000
            )
            .is_err()
        );
        assert!(
            m.confirm(&k, value(&k, 100.0), k.start_ns + 200_000_000)
                .unwrap()
        );
        assert!(
            !m.confirm(&k, value(&k, 101.0), k.start_ns + 300_000_000)
                .unwrap()
        );
        assert!(!m.begin(&k, k.start_ns + 500_000_000).unwrap());
        assert_eq!(m.state(&k), PriceToBeatState::Confirmed(value(&k, 100.0)));
        assert!(m.begin(&key("other", k.start_ns), k.start_ns).unwrap());
        assert!(
            m.begin(&key("first", k.start_ns + 1), k.start_ns + 1)
                .unwrap()
        );
        assert!(PriceToBeatManager::default().begin(&k, k.start_ns).unwrap());
    }
    #[test]
    fn retry_schedule_uses_completion_and_caps_without_refreshing_confirmed() {
        let mut m = PriceToBeatManager::default();
        let mut k = key("first", 1_000_000_000);
        k.expiry_ns = 300_000_000_000;
        let mut now = k.start_ns;
        for delay in [1, 2, 4, 8, 15, 15] {
            assert!(m.begin(&k, now).unwrap());
            now += 50_000_000;
            m.failed(&k, now, &[1000, 2000, 4000, 8000, 15000]).unwrap();
            now += delay * 1_000_000_000;
            assert!(!m.begin(&k, now - 1).unwrap());
        }
        assert!(m.begin(&k, now).unwrap());
        assert!(m.confirm(&k, value(&k, 100.0), now).unwrap());
        m.failed(&k, now, &[1]).unwrap();
        assert!(!m.begin(&k, now + 1_000_000).unwrap());
        assert_eq!(m.state(&k), PriceToBeatState::Confirmed(value(&k, 100.0)));
    }
    #[test]
    fn expiry_and_restored_value() {
        let mut m = PriceToBeatManager::default();
        let k = key("first", 10);
        assert!(m.begin(&k, 10).unwrap());
        assert!(!m.confirm(&k, value(&k, 100.0), k.expiry_ns).unwrap());
        assert_eq!(m.state(&k), PriceToBeatState::Expired);
        let restored = value(&key("second", 10), 99.0);
        m.seed(restored.clone()).unwrap();
        assert!(!m.begin(&restored.key, 10).unwrap());
        assert!(m.seed(value(&restored.key, 101.0)).is_err());
        assert_eq!(
            m.state(&restored.key),
            PriceToBeatState::Confirmed(restored)
        );
        m.retire_before(k.expiry_ns + 1);
        assert_eq!(m.state(&k), PriceToBeatState::Pending);
    }
}
