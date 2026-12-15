use super::*;
use crate::{factor_sources::FactorSourcePlan, sources::binance_factors};
impl MarketDataApplication {
    pub fn seed_factor_bars(&self, events: &[crate::NormalizedEvent]) -> Result<()> {
        self.last_kline.factors.lock().unwrap().seed(events)
    }
    pub(super) fn start_factor_sources(
        &mut self,
        plan: FactorSourcePlan,
        c: crate::config::BinanceConfig,
    ) -> Result<()> {
        let symbols: BTreeSet<_> = c.symbols.iter().map(|s| s.to_ascii_lowercase()).collect();
        crate::ensure(
            plan.inputs
                .iter()
                .all(|k| symbols.contains(&binance_factors::symbol(&k.instrument))),
            "factor instrument missing from Binance symbols",
        )?;
        self.last_kline
            .factors
            .lock()
            .unwrap()
            .bind(&plan, self.factors.clone());
        if self.capture.is_some() {
            let feed = self.feed.clone();
            let sequence = std::sync::atomic::AtomicU64::new(0);
            self.factors.set_recorder(move |input| {
                let n = sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let now = time::now_ns();
                feed.capture_factor(input, now, format!("factor_input:{now}:{n}"));
            });
        }
        Ok(())
    }
}
