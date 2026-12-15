use crate::{reports::EvaluationConfig, samples::*};
use pm_contracts::Outcome;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct EvSums {
    #[serde(default)]
    pub gross_rows: u64,
    #[serde(default)]
    pub net_rows: u64,
    #[serde(default)]
    pub share_fee: bool,
    #[serde(default)]
    pub notional: f64,
    #[serde(default)]
    pub binary_fee_base: f64,
    #[serde(default)]
    pub predict_fee_base: f64,
    #[serde(default)]
    pub predict_fee_rows: u64,
    pub realised: u64,
    pub gross: f64,
    pub net: f64,
    pub edge: f64,
    pub error: f64,
    pub pairs: u64,
    pub paired_loss: f64,
    #[serde(default)]
    pub paired_realised: u64,
    #[serde(default)]
    pub paired_gross_zero: f64,
    #[serde(default)]
    pub paired_gross: f64,
    pub missing: BTreeMap<String, u64>,
}
impl EvSums {
    pub fn apply_fee_rule(&mut self, fee: Option<&crate::reports::FeeRule>) {
        self.net = 0.0;
        self.net_rows = 0;
        self.share_fee = matches!(fee, Some(crate::reports::FeeRule::PredictShares { .. }));
        if self.gross_rows != self.realised {
            return;
        }
        if let Some(net) = fee.and_then(|fee| {
            fee.net_from_sums(
                self.gross,
                self.realised,
                self.notional,
                self.binary_fee_base,
                self.predict_fee_base,
                self.predict_fee_rows,
            )
        }) {
            self.net = net;
            self.net_rows = self.realised;
        }
    }
    pub fn merge(&mut self, s: &Self) {
        self.gross_rows += s.gross_rows;
        self.net_rows += s.net_rows;
        self.share_fee |= s.share_fee;
        self.notional += s.notional;
        self.binary_fee_base += s.binary_fee_base;
        self.predict_fee_base += s.predict_fee_base;
        self.predict_fee_rows += s.predict_fee_rows;
        self.realised += s.realised;
        self.gross += s.gross;
        self.net += s.net;
        self.edge += s.edge;
        self.error += s.error;
        self.pairs += s.pairs;
        self.paired_loss += s.paired_loss;
        self.paired_realised += s.paired_realised;
        self.paired_gross_zero += s.paired_gross_zero;
        self.paired_gross += s.paired_gross;
        for (k, v) in &s.missing {
            *self.missing.entry(k.clone()).or_default() += v;
        }
    }
}
pub fn cost_at(
    data: &MarketData,
    s: &Sample,
    g: Signal,
    delay_ms: i64,
    max_age_ms: i64,
) -> Result<f64, &'static str> {
    let target = s
        .timestamp_ns
        .checked_add(delay_ms * 1_000_000)
        .ok_or("timestamp_overflow")?;
    if target >= data.market.expiry_ns {
        return Err("expired");
    }
    if delay_ms == 0 {
        return if i128::from(target) - i128::from(s.quote_timestamp_ns)
            <= i128::from(max_age_ms) * 1_000_000
        {
            Ok(g.cost)
        } else {
            Err("stale_quote")
        };
    }
    if target > data.quote_watermark_ns {
        return Err("pending_observation");
    }
    let index = data.quotes.partition_point(|q| q.timestamp_ns <= target);
    let q = index
        .checked_sub(1)
        .map(|i| &data.quotes[i])
        .ok_or("missing_quote")?;
    if !q.complete {
        return Err("incomplete_input");
    }
    if !q.valid() {
        return Err("invalid_quote");
    }
    if i128::from(target) - i128::from(q.timestamp_ns) > i128::from(max_age_ms) * 1_000_000 {
        return Err("stale_quote");
    }
    Ok(if g.outcome == Outcome::Yes {
        q.ask.unwrap()
    } else {
        1.0 - q.bid.unwrap()
    })
}
pub fn market_sums(
    data: &MarketData,
    selection: &Selection,
    config: &EvaluationConfig,
) -> Vec<EvSums> {
    let mut sums = vec![EvSums::default(); config.delays_ms.len()];
    let y = data
        .settlement
        .as_ref()
        .filter(|s| s.finalised)
        .map(|s| s.yes_value);
    for (s, g) in selected_with_policy(
        data,
        selection,
        &config.query,
        config.edge_policy,
        config.candidate_strategy.as_ref(),
    ) {
        let zero = cost_at(data, s, g, 0, config.max_quote_age_ms);
        for (&delay, out) in config.delays_ms.iter().zip(&mut sums) {
            match cost_at(data, s, g, delay, config.max_quote_age_ms) {
                Ok(cost) => {
                    if let Ok(zero) = zero {
                        out.pairs += 1;
                        out.paired_loss += cost - zero;
                    }
                    if let Some(y) = y {
                        let y = if g.outcome == Outcome::Yes {
                            y
                        } else {
                            1.0 - y
                        };
                        out.realised += 1;
                        out.gross += y - cost;
                        if let Ok(zero) = zero {
                            out.paired_realised += 1;
                            out.paired_gross_zero += y - zero;
                            out.paired_gross += y - cost;
                        }
                        out.edge += g.edge;
                        out.error += y - g.probability;
                        out.gross_rows += 1;
                        out.notional += cost;
                        out.binary_fee_base += cost * (1.0 - cost);
                        if let Some(base) = crate::reports::FeeRule::predict_fee_base(cost, y) {
                            out.predict_fee_base += base;
                            out.predict_fee_rows += 1;
                        }
                        out.apply_fee_rule(
                            crate::reports::FeeRule::for_market(&data.market, config.fee.as_ref())
                                .as_ref(),
                        );
                    }
                }
                Err(reason) => *out.missing.entry(reason.into()).or_default() += 1,
            }
        }
    }
    sums
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct EvReport {
    #[serde(default)]
    pub quantity_basis: String,
    #[serde(default)]
    pub fee_asset: String,
    pub delay_ms: i64,
    pub gross_ev: Option<f64>,
    #[serde(default)]
    pub realised_rows: u64,
    #[serde(default)]
    pub realised_markets: u64,
    #[serde(default)]
    pub net_realised_rows: u64,
    #[serde(default)]
    pub net_realised_markets: u64,
    #[serde(default)]
    pub paired_realised_rows: u64,
    #[serde(default)]
    pub paired_realised_markets: u64,
    #[serde(default)]
    pub paired_ev0: Option<f64>,
    #[serde(default)]
    pub paired_ev: Option<f64>,
    #[serde(default)]
    pub paired_ev_quote_loss: Option<f64>,
    pub net_ev: Option<f64>,
    pub net_unavailable_reason: Option<String>,
    pub mean_signal_edge: Option<f64>,
    pub mean_prediction_error: Option<f64>,
    pub paired_quote_loss: Option<f64>,
    pub paired_rows: u64,
    pub missing: BTreeMap<String, u64>,
}
pub fn aggregate(
    items: &[EvSums],
    weighting: Weighting,
    delay_ms: i64,
    fee_available: bool,
) -> EvReport {
    aggregate_refs(items.iter(), weighting, delay_ms, fee_available)
}
pub(crate) fn aggregate_refs<'a>(
    items: impl Iterator<Item = &'a EvSums> + Clone,
    weighting: Weighting,
    delay_ms: i64,
    _fee_available: bool,
) -> EvReport {
    let mut missing = BTreeMap::new();
    let mut gross = 0.0;
    let mut net = 0.0;
    let mut denominator = 0.0;
    let mut edge = 0.0;
    let mut error = 0.0;
    let mut loss = 0.0;
    let mut pair_denominator = 0.0;
    let mut paired_gross_zero = 0.0;
    let mut paired_gross = 0.0;
    let mut paired_realised_denominator = 0.0;
    for s in items.clone() {
        let scale = |n: u64| {
            if weighting == Weighting::Slug && n > 0 {
                1.0 / n as f64
            } else {
                1.0
            }
        };
        let w = scale(s.realised);
        gross += s.gross * w;
        net += s.net * w;
        edge += s.edge * w;
        error += s.error * w;
        denominator += s.realised as f64 * w;
        let w = scale(s.pairs);
        loss += s.paired_loss * w;
        pair_denominator += s.pairs as f64 * w;
        // 报价配对可包含未结算行；EV 配对只使用两端均可用且已结算的相同行。
        let w = scale(s.paired_realised);
        paired_gross_zero += s.paired_gross_zero * w;
        paired_gross += s.paired_gross * w;
        paired_realised_denominator += s.paired_realised as f64 * w;
        for (k, v) in &s.missing {
            *missing.entry(k.clone()).or_default() += v;
        }
    }
    let fee_available = items.clone().all(|s| s.net_rows == s.realised);
    let shares = items.clone().any(|s| s.share_fee);
    EvReport {
        quantity_basis: "gross_bought_share".into(),
        fee_asset: if !fee_available {
            "unavailable"
        } else if shares {
            "shares"
        } else {
            "collateral"
        }
        .into(),
        delay_ms,
        gross_ev: (denominator > 0.0).then(|| gross / denominator),
        realised_rows: items.clone().map(|s| s.realised).sum(),
        realised_markets: items.clone().filter(|s| s.realised > 0).count() as u64,
        net_realised_rows: items.clone().map(|s| s.net_rows).sum(),
        net_realised_markets: items.clone().filter(|s| s.net_rows > 0).count() as u64,
        paired_realised_rows: items.clone().map(|s| s.paired_realised).sum(),
        paired_realised_markets: items.clone().filter(|s| s.paired_realised > 0).count() as u64,
        paired_ev0: (paired_realised_denominator > 0.0)
            .then(|| paired_gross_zero / paired_realised_denominator),
        paired_ev: (paired_realised_denominator > 0.0)
            .then(|| paired_gross / paired_realised_denominator),
        paired_ev_quote_loss: (paired_realised_denominator > 0.0)
            .then(|| (paired_gross_zero - paired_gross) / paired_realised_denominator),
        net_ev: (fee_available && denominator > 0.0).then(|| net / denominator),
        net_unavailable_reason: (!fee_available).then(|| "fee_rule_not_configured".into()),
        mean_signal_edge: (denominator > 0.0).then(|| edge / denominator),
        mean_prediction_error: (denominator > 0.0).then(|| error / denominator),
        paired_quote_loss: (pair_denominator > 0.0).then(|| loss / pair_denominator),
        paired_rows: items.clone().map(|s| s.pairs).sum(),
        missing,
    }
}
