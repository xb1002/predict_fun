use anyhow::{Result, ensure};
use pm_contracts::{Outcome, Validate};
use pm_strategies::{
    LimitPriceCap, TailIocV1Config, TakerIocV1Config,
    kernel::{taker_limit_target, tick_price},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "name")]
pub enum StrategySpec {
    #[serde(rename = "model_probability")]
    ModelOnly,
    #[serde(rename = "taker_ioc_v1")]
    Taker(TakerIocV1Config),
    #[serde(rename = "tail_ioc_v1")]
    Tail(TailIocV1Config),
}
impl Default for StrategySpec {
    fn default() -> Self {
        Self::Taker(TakerIocV1Config::default())
    }
}
impl StrategySpec {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::ModelOnly => {}
            Self::Taker(c) => c.validate()?,
            Self::Tail(c) => c.validate()?,
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Identity {
    pub run_id: String,
    pub slug: String,
    pub model_version: String,
    pub parameter_version: String,
    pub sampling: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Market {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition: Option<pm_contracts::auxiliary::MarketDefinition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_windows: Option<Vec<Window>>,
    pub identity: Identity,
    pub condition_id: String,
    pub yes_token: String,
    pub no_token: String,
    pub start_ns: i64,
    pub expiry_ns: i64,
    pub tick_size: f64,
    pub strategy: StrategySpec,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Sample {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_sequence: Option<u64>,
    pub timestamp_ns: i64,
    pub input_timestamp_ns: i64,
    pub fair: f64,
    pub raw_fair: Option<f64>,
    pub bid: f64,
    pub ask: f64,
    pub quote_timestamp_ns: i64,
    pub spot_age_ns: Option<i64>,
    pub book_age_ns: Option<i64>,
    pub submitted_intents: usize,
    pub no_trade_reason: Option<String>,
}
impl Sample {
    pub fn validate(&self) -> Result<()> {
        ensure!(!self.id.is_empty(), "sample id 为空");
        ensure!((0.0..=1.0).contains(&self.fair), "fair 非有效概率");
        ensure!(
            self.raw_fair.is_none_or(|p| (0.0..=1.0).contains(&p)),
            "raw fair 非有效概率"
        );
        ensure!(
            0.0 <= self.bid && self.bid < self.ask && self.ask <= 1.0,
            "无效盘口"
        );
        ensure!(self.quote_timestamp_ns <= self.timestamp_ns, "报价来自未来");
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Quote {
    pub timestamp_ns: i64,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    /// 断线/溢出期间 false，恢复后必须收到完整报价才能改回 true。
    pub complete: bool,
}
impl Quote {
    pub fn valid(&self) -> bool {
        self.complete && matches!((self.bid,self.ask), (Some(b),Some(a)) if 0.0<=b && b<a && a<=1.0)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Settlement {
    pub revision: u64,
    pub confirmed_at_ns: i64,
    pub yes_value: f64,
    pub finalised: bool,
    pub source: String,
}
impl Settlement {
    pub fn binary(&self) -> Option<f64> {
        (self.finalised && (self.yes_value == 0.0 || self.yes_value == 1.0))
            .then_some(self.yes_value)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MarketData {
    pub market: Market,
    pub samples: Vec<Sample>,
    pub quotes: Vec<Quote>,
    pub settlement: Option<Settlement>,
    /// 此时刻以前的报价流已处理，不是系统当前墙钟时间。
    pub quote_watermark_ns: i64,
    pub incomplete_reasons: Vec<String>,
}
impl MarketData {
    pub fn validate(&self) -> Result<()> {
        let m = &self.market;
        ensure!(
            !m.identity.run_id.is_empty() && !m.identity.slug.is_empty(),
            "市场身份为空"
        );
        ensure!(
            m.expiry_ns > m.start_ns && m.tick_size.is_finite() && m.tick_size > 0.0,
            "无效市场时间/精度"
        );
        m.strategy.validate()?;
        if let Some(windows) = &m.strategy_windows {
            for window in windows {
                window.validate()?;
            }
            ensure!(
                windows.windows(2).all(|w| w[0].end_ns <= w[1].start_ns),
                "策略生效窗口重叠/未排序"
            );
        }
        let mut ids = std::collections::BTreeSet::new();
        for s in &self.samples {
            s.validate()?;
            ensure!(ids.insert(&s.id), "重复 sample id");
        }
        ensure!(
            self.samples
                .windows(2)
                .all(|s| (s[0].timestamp_ns, &s[0].id) <= (s[1].timestamp_ns, &s[1].id)),
            "samples 未排序"
        );
        ensure!(
            self.quotes
                .windows(2)
                .all(|q| q[0].timestamp_ns <= q[1].timestamp_ns),
            "quotes 未排序"
        );
        if let Some(s) = &self.settlement {
            ensure!(
                (0.0..=1.0).contains(&s.yes_value) && !s.source.is_empty(),
                "无效结算"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Weighting {
    Row,
    Slug,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Condition {
    All,
    Candidate,
    AtLeast {
        edge: f64,
    },
    Between {
        low: f64,
        high: f64,
        inclusive_high: bool,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Selection {
    pub condition: Condition,
    pub first: Option<usize>,
    pub weighting: Weighting,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Window {
    pub start_ns: i64,
    pub end_ns: i64,
}
impl Window {
    pub fn contains(&self, t: i64) -> bool {
        self.start_ns <= t && t < self.end_ns
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(self.start_ns < self.end_ns, "空窗口");
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Query {
    pub window: Option<Window>,
    pub run_id: Option<String>,
    pub model_version: Option<String>,
    pub parameter_version: Option<String>,
    pub sampling: Option<String>,
    pub outcome: Option<Outcome>,
    pub remaining_seconds: Option<[f64; 2]>,
    pub probability: Option<[f64; 2]>,
    pub spread: Option<[f64; 2]>,
    pub max_spot_age_ms: Option<i64>,
    pub max_book_age_ms: Option<i64>,
}
impl Query {
    pub fn matches_market(&self, m: &Market) -> bool {
        let i = &m.identity;
        [
            (&self.run_id, &i.run_id),
            (&self.model_version, &i.model_version),
            (&self.parameter_version, &i.parameter_version),
            (&self.sampling, &i.sampling),
        ]
        .iter()
        .all(|(filter, value)| filter.as_ref().is_none_or(|f| f == *value))
    }
    pub fn matches_sample(&self, m: &Market, s: &Sample, signal: Signal) -> bool {
        let in_range =
            |range: Option<[f64; 2]>, v: f64| range.is_none_or(|[lo, hi]| lo <= v && v < hi);
        self.outcome.is_none_or(|o| o == signal.outcome)
            && in_range(
                self.remaining_seconds,
                (m.expiry_ns - s.timestamp_ns) as f64 / 1e9,
            )
            && in_range(self.probability, signal.probability)
            && in_range(self.spread, s.ask - s.bid)
            && self
                .max_spot_age_ms
                .is_none_or(|a| s.spot_age_ns.is_some_and(|n| n >= 0 && n / 1_000_000 <= a))
            && self
                .max_book_age_ms
                .is_none_or(|a| s.book_age_ns.is_some_and(|n| n >= 0 && n / 1_000_000 <= a))
    }
    pub fn validate(&self) -> Result<()> {
        if let Some(w) = self.window {
            w.validate()?;
        }
        for r in [self.remaining_seconds, self.probability, self.spread]
            .into_iter()
            .flatten()
        {
            ensure!(
                r[0].is_finite() && r[1].is_finite() && r[0] < r[1],
                "无效筛选区间"
            );
        }
        ensure!(
            self.max_spot_age_ms.is_none_or(|a| a >= 0)
                && self.max_book_age_ms.is_none_or(|a| a >= 0),
            "无效年龄"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub struct Signal {
    pub outcome: Outcome,
    pub probability: f64,
    pub raw_probability: Option<f64>,
    pub market_probability: f64,
    pub cost: f64,
    pub edge: f64,
    pub raw_edge: Option<f64>,
    pub confirmed_edge: Option<f64>,
    pub candidate: bool,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EdgePolicy {
    #[default]
    ConfirmRaw,
    FairOnly,
}

/// 模型评价独立选择确认 Edge 最大的方向，平局选 YES，不读取策略参数。
pub fn model_signal(s: &Sample, policy: EdgePolicy) -> Signal {
    let ye = s.fair - s.ask;
    let ne = s.bid - s.fair;
    let yr = s.raw_fair.map(|p| p - s.ask);
    let nr = s.raw_fair.map(|p| s.bid - p);
    let yc = if policy == EdgePolicy::ConfirmRaw {
        yr.map(|e| e.min(ye))
    } else {
        Some(ye)
    };
    let nc = if policy == EdgePolicy::ConfirmRaw {
        nr.map(|e| e.min(ne))
    } else {
        Some(ne)
    };
    let yes = yc.unwrap_or(ye) >= nc.unwrap_or(ne) - 1e-12;
    Signal {
        outcome: if yes { Outcome::Yes } else { Outcome::No },
        probability: if yes { s.fair } else { 1.0 - s.fair },
        raw_probability: s.raw_fair.map(|p| if yes { p } else { 1.0 - p }),
        market_probability: if yes {
            (s.bid + s.ask) / 2.0
        } else {
            1.0 - (s.bid + s.ask) / 2.0
        },
        cost: if yes { s.ask } else { 1.0 - s.bid },
        edge: if yes { ye } else { ne },
        raw_edge: if yes { yr } else { nr },
        confirmed_edge: if yes { yc } else { nc },
        candidate: false,
    }
}

/// 只计算信号资格，不读取账户状态，不推进策略状态机。
pub fn signal(m: &Market, s: &Sample) -> Signal {
    let (threshold, raw, window, tail) = match &m.strategy {
        StrategySpec::ModelOnly => {
            let mut result = model_signal(s, EdgePolicy::FairOnly);
            result.candidate = false;
            return result;
        }
        StrategySpec::Taker(c) => (
            c.start_edge,
            c.require_raw_fair_confirmation,
            c.trade_window_ns,
            false,
        ),
        StrategySpec::Tail(c) => (
            c.start_edge,
            c.require_raw_fair_confirmation,
            c.trade_window_ns,
            true,
        ),
    };
    let ye = s.fair - s.ask;
    let ne = s.bid - s.fair;
    let yr = s.raw_fair.map(|p| p - s.ask);
    let nr = s.raw_fair.map(|p| s.bid - p);
    let yc = if raw { yr.map(|e| e.min(ye)) } else { Some(ye) };
    let nc = if raw { nr.map(|e| e.min(ne)) } else { Some(ne) };
    let yqual = yc.is_some_and(|e| e >= threshold - 1e-12);
    let nqual = nc.is_some_and(|e| e >= threshold - 1e-12);
    let yes = if tail && yqual {
        true
    } else if tail && nqual {
        false
    } else {
        yc.unwrap_or(ye) >= nc.unwrap_or(ne) - 1e-12
    };
    let remaining = i128::from(m.expiry_ns) - i128::from(s.timestamp_ns);
    let time_ok = m
        .strategy_windows
        .as_ref()
        .is_none_or(|windows| windows.iter().any(|w| w.contains(s.timestamp_ns)))
        && if tail || window > 0 {
            remaining > 0 && (window == 0 || remaining <= i128::from(window))
        } else {
            true
        };
    let probability = if yes { s.fair } else { 1.0 - s.fair };
    let limit_ok = match &m.strategy {
        StrategySpec::ModelOnly => false,
        StrategySpec::Taker(c) => tick_price(
            taker_limit_target(
                s.fair,
                m.tick_size,
                if yes { Outcome::Yes } else { Outcome::No },
                c,
            ),
            m.tick_size,
            !yes,
        )
        .is_ok_and(|p| p > 0.0 && p < 1.0),
        StrategySpec::Tail(c) => {
            let cap = match c.limit_price_cap {
                LimitPriceCap::Price(p) => p,
                LimitPriceCap::Fair => probability,
            };
            tick_price(
                (probability - c.start_edge + c.slippage_tolerance)
                    .min(cap)
                    .min(1.0 - m.tick_size),
                m.tick_size,
                false,
            )
            .is_ok_and(|p| p > 0.0 && p < 1.0)
                && probability >= c.probability_threshold - 1e-12
        }
    };
    Signal {
        outcome: if yes { Outcome::Yes } else { Outcome::No },
        probability,
        raw_probability: s.raw_fair.map(|p| if yes { p } else { 1.0 - p }),
        market_probability: if yes {
            (s.bid + s.ask) / 2.0
        } else {
            1.0 - (s.bid + s.ask) / 2.0
        },
        cost: if yes { s.ask } else { 1.0 - s.bid },
        edge: if yes { ye } else { ne },
        raw_edge: if yes { yr } else { nr },
        confirmed_edge: if yes { yc } else { nc },
        candidate: time_ok && limit_ok && if yes { yqual } else { nqual },
    }
}

pub fn selected<'a>(
    data: &'a MarketData,
    selection: &Selection,
    query: &Query,
) -> Vec<(&'a Sample, Signal)> {
    selected_with_policy(data, selection, query, EdgePolicy::default(), None)
}

pub fn selected_with_policy<'a>(
    data: &'a MarketData,
    selection: &Selection,
    query: &Query,
    policy: EdgePolicy,
    strategy: Option<&StrategySpec>,
) -> Vec<(&'a Sample, Signal)> {
    if !query.matches_market(&data.market) {
        return vec![];
    }
    let mut market = data.market.clone();
    if let Some(strategy) = strategy {
        market.strategy = strategy.clone();
    }
    data.samples
        .iter()
        .map(|s| {
            (
                s,
                if matches!(selection.condition, Condition::Candidate) {
                    signal(&market, s)
                } else {
                    model_signal(s, policy)
                },
            )
        })
        .filter(|(s, g)| {
            query.matches_sample(&data.market, s, *g)
                && match selection.condition {
                    Condition::All => true,
                    Condition::Candidate => g.candidate,
                    Condition::AtLeast { edge } => {
                        g.confirmed_edge.is_some_and(|e| e >= edge - 1e-12)
                    }
                    Condition::Between {
                        low,
                        high,
                        inclusive_high,
                    } => g
                        .confirmed_edge
                        .is_some_and(|e| e >= low && (e < high || inclusive_high && e <= high)),
                }
        })
        .take(selection.first.unwrap_or(usize::MAX))
        .filter(|(s, _)| query.window.is_none_or(|w| w.contains(s.timestamp_ns)))
        .collect()
}
