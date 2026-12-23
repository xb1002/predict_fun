use crate::adjustments::DepthFilter;
use anyhow::{Result, ensure};
use pm_contracts::QuoteEvent;
use std::collections::VecDeque;

#[derive(Clone, Debug, PartialEq)]
pub struct PricingConfig {
    pub max_bbo_age_ns: i64,
}

pub fn oracle_matches(symbol: &str, context_symbol: &str) -> bool {
    let asset = context_symbol.trim().to_ascii_lowercase();
    let asset = asset.strip_suffix("usdt").unwrap_or(&asset);
    symbol.eq_ignore_ascii_case(asset)
        || symbol.eq_ignore_ascii_case(&format!("{asset}/usd"))
        || symbol.eq_ignore_ascii_case(&format!("{asset}usdt"))
}

#[derive(Clone, Debug)]
pub struct Bbo {
    pub visible: i64,
    pub received: i64,
    pub obi: Option<f32>,
    total_qty: Option<f64>,
    mid: f64,
    source: i64,
}

impl Bbo {
    fn age_ns(&self, now: i64) -> i64 {
        now.saturating_sub(self.received.min(self.source)).max(0)
    }
}

#[derive(Clone, Debug)]
pub struct PricingPriceStream {
    symbol: String,
    instrument_id: String,
    config: PricingConfig,
    bbo: VecDeque<Bbo>,
    latest_spot: Option<Bbo>,
    depth: Option<DepthFilter>,
}

pub struct PricingInputSnapshot {
    pub spot: f64,
    pub spot_timestamp_ns: i64,
    pub spot_age_ns: i64,
}

impl PricingPriceStream {
    fn matches_quote(&self, id: &str) -> bool {
        id == self.instrument_id
            || id.eq_ignore_ascii_case(&self.symbol)
            || self
                .instrument_id
                .split('.')
                .next()
                .is_some_and(|base| id.eq_ignore_ascii_case(base))
    }
    pub fn accepts(&self, event: &pm_contracts::CanonicalEvent) -> bool {
        match event {
            pm_contracts::CanonicalEvent::Quote(q) => self.matches_quote(&q.instrument_id),
            pm_contracts::CanonicalEvent::OraclePrice(o) => oracle_matches(&o.symbol, &self.symbol),
            _ => false,
        }
    }
    pub fn new(
        symbol: String,
        instrument_id: String,
        config: impl Into<PricingConfig>,
    ) -> Result<Self> {
        let config = config.into();
        ensure!(
            !symbol.trim().is_empty() && !instrument_id.trim().is_empty(),
            "missing price identity"
        );
        ensure!(config.max_bbo_age_ns >= 0, "invalid price policy");
        Ok(Self {
            symbol,
            instrument_id,
            config,
            bbo: VecDeque::new(),
            latest_spot: None,
            depth: None,
        })
    }
    pub fn enable_depth_filter(&mut self, start_ns: i64, half_life_ms: u64) {
        self.depth = (half_life_ms > 0).then(|| DepthFilter::new(start_ns, half_life_ms));
    }
    pub fn smoothed_obi(&self, at: i64) -> Option<f64> {
        self.depth.as_ref()?.value(at)
    }
    pub fn inherit_history(&mut self, other: &Self) -> Result<()> {
        ensure!(
            self.symbol == other.symbol
                && self.instrument_id == other.instrument_id
                && self.config == other.config,
            "incompatible price history"
        );
        self.bbo.clone_from(&other.bbo);
        self.latest_spot.clone_from(&other.latest_spot);
        if let Some(filter) = &mut self.depth {
            for bbo in &self.bbo {
                filter.observe(bbo.received, bbo.obi, bbo.total_qty);
            }
        }
        Ok(())
    }
    pub fn current(
        &self,
        now: i64,
    ) -> std::result::Result<pm_contracts::PricingPriceSample, pm_contracts::PricingPriceUnavailable>
    {
        self.price_at(now)
    }
    pub fn price_at(
        &self,
        now: i64,
    ) -> std::result::Result<pm_contracts::PricingPriceSample, pm_contracts::PricingPriceUnavailable>
    {
        use pm_contracts::{PricingPriceSample, PricingPriceUnavailable as U};
        let b = self
            .bbo
            .iter()
            .rev()
            .find(|b| b.visible <= now)
            .ok_or(U::Missing)?;
        if b.age_ns(now) > self.config.max_bbo_age_ns {
            return Err(U::Stale);
        }
        Ok(PricingPriceSample {
            value: b.mid,
            source_ns: b.source,
            received_ns: b.received,
            available_ns: b.visible,
        })
    }

    pub fn latest_spot(&self) -> Option<&Bbo> {
        self.latest_spot.as_ref()
    }

    pub fn receive_quote(&mut self, quote: &QuoteEvent, received: i64) -> Result<bool> {
        ensure!(
            self.matches_quote(&quote.instrument_id),
            "price symbol mismatch"
        );
        pm_contracts::Validate::validate(quote)?;
        ensure!(
            quote.bid > 0.0 && quote.ask > 0.0 && ((quote.bid + quote.ask) / 2.0).is_finite(),
            "invalid spot"
        );
        let sample = Bbo {
            visible: quote.envelope.ts_init_ns.max(quote.envelope.ts_event_ns),
            received,
            mid: (quote.bid + quote.ask) / 2.0,
            obi: quote.obi,
            total_qty: quote.total_qty,
            source: quote.envelope.ts_event_ns,
        };
        if self
            .latest_spot
            .as_ref()
            .is_some_and(|old| sample.received < old.received || sample.visible < old.visible)
        {
            return Ok(false);
        }
        if let Some(filter) = &mut self.depth {
            filter.observe(received, sample.obi, sample.total_qty);
        }
        self.latest_spot = Some(sample.clone());
        if self.bbo.back().is_none_or(|b| sample.visible >= b.visible) {
            self.bbo.push_back(sample);
            if self.bbo.len() > 4096 {
                self.bbo.pop_front();
            }
        }
        Ok(true)
    }

    pub fn unavailable_reason(&self, now: i64, max_bbo_age_ns: i64) -> Option<&'static str> {
        let Some(spot) = self.latest_spot.as_ref() else {
            return Some("spot_missing");
        };
        if spot.age_ns(now) > max_bbo_age_ns {
            return Some("spot_stale");
        }
        None
    }

    pub fn snapshot(&self, timestamp: i64) -> PricingInputSnapshot {
        let latest = self.latest_spot.as_ref().expect("spot readiness checked");
        PricingInputSnapshot {
            spot: latest.mid,
            spot_timestamp_ns: latest.received,
            spot_age_ns: latest.age_ns(timestamp),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signal_age_and_input_gate_use_the_same_older_clock() -> Result<()> {
        let mut feed = PricingPriceStream::new(
            "BTC".into(),
            "BTC.SPOT".into(),
            PricingConfig {
                max_bbo_age_ns: 1000,
            },
        )?;
        for (source, received) in [(100, 180), (180, 100)] {
            feed.latest_spot = Some(Bbo {
                visible: 180,
                received,
                source,
                obi: None,
                total_qty: None,
                mid: 40_000.,
            });
            let s = feed.snapshot(1101);
            assert_eq!(s.spot_timestamp_ns, received);
            assert_eq!(s.spot_age_ns, 1001);
            assert_eq!(feed.unavailable_reason(1101, 1000), Some("spot_stale"));
            assert!(feed.unavailable_reason(1101, 1001).is_none());
        }
        Ok(())
    }
}
