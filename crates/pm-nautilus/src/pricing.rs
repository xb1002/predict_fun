use pm_contracts::{CanonicalEvent, MarketSnapshot, Pricer};
use pm_models::{data::Bar, engine::PricingEngine};

/// 行情更新与准备交给模型，包装不复制 RV 特征或定价算法。
pub trait LivePricer: Pricer {
    /// 输入可在准备后被后台更新或修订；None 只跳过本次决策。
    fn try_price(
        &mut self,
        snapshot: &MarketSnapshot,
    ) -> Result<Option<pm_contracts::PricingResult>, Self::Error> {
        self.price(snapshot).map(Some)
    }
    fn unavailable_reason(&self, _snapshot: &MarketSnapshot) -> &'static str {
        "pricing_unavailable"
    }
    fn on_rv_timer(
        &mut self,
        _market: &pm_contracts::MarketContext,
        _now: i64,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
    fn on_event(&mut self, _event: &CanonicalEvent) -> Result<(), Self::Error> {
        Ok(())
    }
    fn prepare(&mut self, _snapshot: &MarketSnapshot) -> Result<bool, Self::Error> {
        Ok(true)
    }
}
impl LivePricer for PricingEngine {
    fn unavailable_reason(&self, s: &MarketSnapshot) -> &'static str {
        if !self.rv_runtime.history_ready() {
            "rv_history_not_ready"
        } else if !self.supports_horizon(s.horizon_seconds()) {
            "unsupported_horizon"
        } else if !self.rv_runtime.ready() {
            "rv_prediction_not_ready"
        } else if !self.rv_runtime.can_predict(s.timestamp_ns) {
            "rv_prediction_stale_or_future"
        } else {
            "pricing_unavailable"
        }
    }
    fn on_rv_timer(
        &mut self,
        market: &pm_contracts::MarketContext,
        now: i64,
    ) -> Result<(), Self::Error> {
        let Some(latest) = self.latest_bar_timestamp_ns() else {
            return Ok(());
        };
        if latest < market.start_ns
            || latest >= market.expiry_ns
            || now - latest > self.rv_runtime.max_prediction_age_ns()
        {
            return Ok(());
        }
        let horizon = self.prediction_horizon_for_market(market.start_ns, market.expiry_ns, now);
        if horizon <= 0.0 {
            return Ok(());
        }
        match self.update_prediction(horizon) {
            Err(pm_models::ModelError::Invalid(message))
                if message == "OHLCV 尾部时间序列不连续" =>
            {
                Ok(())
            }
            result => result.map(|_| ()),
        }
    }
    fn on_event(&mut self, event: &CanonicalEvent) -> Result<(), Self::Error> {
        if let CanonicalEvent::Bar(b) = event {
            self.update_bar(Bar::from(b))?;
        }
        Ok(())
    }
    fn prepare(&mut self, s: &MarketSnapshot) -> Result<bool, Self::Error> {
        if !self.rv_runtime.history_ready() || !self.supports_horizon(s.horizon_seconds()) {
            return Ok(false);
        }
        Ok(self.can_price_snapshot(s))
    }
}
