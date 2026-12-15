use crate::{
    probability::{ScoreSums, Scores},
    samples::*,
    storage,
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FeeRule {
    PerShare { amount: f64, version: String },
    Notional { rate: f64, version: String },
    BinaryTaker { rate: f64, version: String },
    PredictShares { rate_bps: u32, version: String },
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum FeeSource {
    MarketDefault,
    ExplicitResearch,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ResolvedFeePolicy {
    pub rule: FeeRule,
    pub source: FeeSource,
}
impl FeeRule {
    pub fn policy_id(&self) -> String {
        match self {
            Self::PerShare { version, amount } => format!("per_share:{version}:{amount}"),
            Self::Notional { version, rate } => format!("notional:{version}:{rate}"),
            Self::BinaryTaker { version, rate } => format!("binary_taker:{version}:{rate}"),
            Self::PredictShares { version, rate_bps } => {
                format!("predict_shares:{version}:{rate_bps}")
            }
        }
    }
    pub fn per_share(&self, price: f64) -> f64 {
        match self {
            Self::PerShare { amount, .. } => *amount,
            Self::Notional { rate, .. } => price * rate,
            Self::BinaryTaker { rate, .. } => rate * price * (1.0 - price),
            Self::PredictShares { .. } => 0.0,
        }
    }
    pub fn net_ev(&self, price: f64, payout: f64) -> f64 {
        match self {
            Self::PredictShares { rate_bps, .. } => {
                payout * (1.0 - f64::from(*rate_bps) / 10_000.0 * price.min(1.0 - price) / price)
                    - price
            }
            _ => payout - price - self.per_share(price),
        }
    }
    pub fn predict_fee_base(price: f64, payout: f64) -> Option<f64> {
        (price > 0.0 && price <= 1.0 && price.is_finite() && payout.is_finite())
            .then(|| payout * price.min(1.0 - price) / price)
    }
    pub fn net_from_sums(
        &self,
        gross: f64,
        realised: u64,
        notional: f64,
        binary_fee_base: f64,
        predict_fee_base: f64,
        predict_fee_rows: u64,
    ) -> Option<f64> {
        match self {
            Self::PerShare { amount, .. } => Some(gross - amount * realised as f64),
            Self::Notional { rate, .. } => Some(gross - rate * notional),
            Self::BinaryTaker { rate, .. } => Some(gross - rate * binary_fee_base),
            Self::PredictShares { rate_bps, .. } => (predict_fee_rows == realised)
                .then(|| gross - f64::from(*rate_bps) / 10_000.0 * predict_fee_base),
        }
    }
    pub fn for_market(market: &Market, configured: Option<&Self>) -> Option<Self> {
        Self::resolve(market, configured).map(|policy| policy.rule)
    }
    pub fn resolve(_market: &Market, configured: Option<&Self>) -> Option<ResolvedFeePolicy> {
        configured.map(|rule| ResolvedFeePolicy {
            rule: rule.clone(),
            source: FeeSource::ExplicitResearch,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct EvaluationConfig {
    pub edge_policy: EdgePolicy,
    pub candidate_strategy: Option<StrategySpec>,
    pub separate_strategy_groups: bool,
    pub historical_sample_interval_ms: u64,
    pub query: Query,
    pub selections: Vec<Selection>,
    pub delays_ms: Vec<i64>,
    pub max_quote_age_ms: i64,
    pub log_loss_epsilon: f64,
    pub fee: Option<FeeRule>,
    pub bootstrap_repeats: usize,
    pub bootstrap_seed: u64,
}
impl Default for EvaluationConfig {
    fn default() -> Self {
        let mut selections = vec![];
        for condition in [Condition::All, Condition::Candidate] {
            for weighting in [Weighting::Row, Weighting::Slug] {
                selections.push(Selection {
                    condition,
                    first: None,
                    weighting,
                });
            }
        }
        for i in 0..=50 {
            for first in [Some(1), Some(10), Some(30), Some(50), None] {
                let mut conditions = vec![Condition::AtLeast {
                    edge: i as f64 / 100.0,
                }];
                if i < 50 {
                    conditions.push(Condition::Between {
                        low: i as f64 / 100.0,
                        high: (i + 1) as f64 / 100.0,
                        inclusive_high: false,
                    });
                } else {
                    conditions.push(Condition::Between {
                        low: 0.5,
                        high: 1.0,
                        inclusive_high: true,
                    });
                }
                for condition in conditions {
                    selections.push(Selection {
                        condition,
                        first,
                        weighting: Weighting::Slug,
                    });
                    if first.is_none() {
                        selections.push(Selection {
                            condition,
                            first,
                            weighting: Weighting::Row,
                        });
                    }
                }
            }
        }
        Self {
            edge_policy: EdgePolicy::default(),
            candidate_strategy: None,
            separate_strategy_groups: false,
            historical_sample_interval_ms: 10,
            query: Query::default(),
            selections,
            delays_ms: vec![0, 200, 300, 500, 1000],
            max_quote_age_ms: 5000,
            log_loss_epsilon: 1e-15,
            fee: None,
            bootstrap_repeats: 500,
            bootstrap_seed: 42,
        }
    }
}
impl EvaluationConfig {
    pub fn uses_recorded_strategy(&self) -> bool {
        self.candidate_strategy.is_none()
            && self
                .selections
                .iter()
                .any(|s| matches!(s.condition, Condition::Candidate))
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(strategy) = &self.candidate_strategy {
            ensure!(
                !matches!(strategy, StrategySpec::ModelOnly),
                "中性评价不能作为策略候选研究"
            );
            strategy.validate()?;
        }
        ensure!(
            matches!(self.historical_sample_interval_ms, 10 | 50 | 100),
            "评价采样仅支持 10ms、50ms 或 100ms"
        );
        self.query.validate()?;
        ensure!(
            self.max_quote_age_ms >= 0 && self.max_quote_age_ms <= i64::MAX / 1_000_000,
            "无效报价年龄"
        );
        ensure!(
            self.log_loss_epsilon > 0.0 && self.log_loss_epsilon < 0.5,
            "无效 epsilon"
        );
        ensure!(
            !self.delays_ms.is_empty()
                && self
                    .delays_ms
                    .iter()
                    .all(|n| *n >= 0 && *n <= i64::MAX / 1_000_000),
            "无效延迟"
        );
        let unique: std::collections::BTreeSet<_> = self.delays_ms.iter().collect();
        ensure!(unique.len() == self.delays_ms.len(), "重复延迟");
        ensure!(!self.selections.is_empty(), "没有选样配置");
        ensure!(
            self.bootstrap_repeats <= 10000,
            "bootstrap_repeats 超过上限 10000"
        );
        for s in &self.selections {
            ensure!(s.first != Some(0), "first 必须大于零");
            match s.condition {
                Condition::AtLeast { edge } => ensure!(edge.is_finite(), "无效 edge"),
                Condition::Between { low, high, .. } => ensure!(
                    low.is_finite() && high.is_finite() && low < high,
                    "无效 edge 分箱"
                ),
                _ => {}
            }
        }
        if let Some(f) = &self.fee {
            let (amount, version) = match f {
                FeeRule::PerShare { amount, version } => (*amount, version),
                FeeRule::Notional { rate, version } | FeeRule::BinaryTaker { rate, version } => {
                    (*rate, version)
                }
                FeeRule::PredictShares { rate_bps, version } => {
                    ensure!(*rate_bps <= 10_000, "份额费率超出范围");
                    (f64::from(*rate_bps), version)
                }
            };
            ensure!(
                amount.is_finite() && amount >= 0.0 && !version.is_empty(),
                "无效费用规则"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ProbabilitySums {
    pub selected_rows: u64,
    pub pending_rows: u64,
    pub non_binary_rows: u64,
    pub model: ScoreSums,
    pub market: ScoreSums,
    pub raw: ScoreSums,
    pub raw_common_model: ScoreSums,
    pub raw_common_market: ScoreSums,
    pub first_timestamp_ns: Option<i64>,
    pub last_timestamp_ns: Option<i64>,
}
pub fn probability_sums(
    data: &MarketData,
    selection: &Selection,
    config: &EvaluationConfig,
) -> ProbabilitySums {
    let mut sums = ProbabilitySums::default();
    for (s, g) in selected_with_policy(
        data,
        selection,
        &config.query,
        config.edge_policy,
        config.candidate_strategy.as_ref(),
    ) {
        sums.selected_rows += 1;
        sums.first_timestamp_ns.get_or_insert(s.timestamp_ns);
        sums.last_timestamp_ns = Some(s.timestamp_ns);
        let Some(settlement) = data.settlement.as_ref().filter(|s| s.finalised) else {
            sums.pending_rows += 1;
            continue;
        };
        let Some(yes) = settlement.binary() else {
            sums.non_binary_rows += 1;
            continue;
        };
        let directional = !matches!(selection.condition, Condition::All);
        let (p, raw, mid, y) = if directional {
            (
                g.probability,
                g.raw_probability,
                g.market_probability,
                if g.outcome == pm_contracts::Outcome::Yes {
                    yes
                } else {
                    1.0 - yes
                },
            )
        } else {
            (s.fair, s.raw_fair, (s.bid + s.ask) / 2.0, yes)
        };
        sums.model.observe(p, y, config.log_loss_epsilon);
        sums.market.observe(mid, y, config.log_loss_epsilon);
        if let Some(raw) = raw {
            sums.raw.observe(raw, y, config.log_loss_epsilon);
            sums.raw_common_model.observe(p, y, config.log_loss_epsilon);
            sums.raw_common_market
                .observe(mid, y, config.log_loss_epsilon);
        }
    }
    sums
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProbabilityReport {
    pub selected_rows: u64,
    pub selected_markets: u64,
    pub settled_markets: u64,
    pub pending_rows: u64,
    pub non_binary_rows: u64,
    pub model: Option<Scores>,
    pub market: Option<Scores>,
    pub raw: Option<Scores>,
    pub raw_common_model: Option<Scores>,
    pub raw_common_market: Option<Scores>,
    pub paired_brier_advantage: Option<f64>,
    pub paired_log_loss_advantage: Option<f64>,
    pub first_timestamp_ns: Option<i64>,
    pub last_timestamp_ns: Option<i64>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Cell {
    pub selection: Selection,
    pub probability: ProbabilityReport,
    pub edge_ev: Vec<crate::edge_ev::EvReport>,
    #[serde(default)]
    pub uncertainty: Option<crate::uncertainty::CellIntervals>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct GroupReport {
    #[serde(default)]
    pub scope: GroupScope,
    #[serde(default)]
    pub strategy: Option<StrategySpec>,
    pub identity: Identity,
    pub cells: Vec<Cell>,
    pub market_count: usize,
    #[serde(default)]
    pub fee_policies: Vec<FeePolicyUsage>,
    #[serde(default)]
    pub fee_unavailable_markets: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct FeePolicyUsage {
    pub rule: FeeRule,
    pub source: FeeSource,
    pub assumed: bool,
    #[serde(default)]
    pub rounding_version: String,
    pub market_count: usize,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum GroupScope {
    #[default]
    Legacy,
    Model,
    Strategy,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Report {
    pub schema_version: u32,
    pub evaluation_version: String,
    pub config: EvaluationConfig,
    pub groups: Vec<GroupReport>,
    pub incomplete_markets: BTreeMap<String, Vec<String>>,
}

pub fn aggregate_probability(items: &[ProbabilitySums], weighting: Weighting) -> ProbabilityReport {
    aggregate_probability_refs(items.iter(), weighting)
}
fn aggregate_probability_refs<'a>(
    items: impl Iterator<Item = &'a ProbabilitySums> + Clone,
    weighting: Weighting,
) -> ProbabilityReport {
    let mut model = ScoreSums::default();
    let mut market = ScoreSums::default();
    let mut raw = ScoreSums::default();
    let mut raw_model = ScoreSums::default();
    let mut raw_market = ScoreSums::default();
    for p in items.clone() {
        let scale = if weighting == Weighting::Slug && p.model.rows > 0 {
            1.0 / p.model.rows as f64
        } else {
            1.0
        };
        model.merge(&p.model, scale);
        market.merge(&p.market, scale);
        let scale = if weighting == Weighting::Slug && p.raw.rows > 0 {
            1.0 / p.raw.rows as f64
        } else {
            1.0
        };
        raw.merge(&p.raw, scale);
        raw_model.merge(&p.raw_common_model, scale);
        raw_market.merge(&p.raw_common_market, scale);
    }
    // 校准图合并加权桶；Slug等权ECE必须先在各市场内计算，避免桶偏差互相抵消。
    let finish = |sums: &ScoreSums, get: fn(&ProbabilitySums) -> &ScoreSums| {
        let mut result = sums.finish();
        if weighting == Weighting::Slug
            && let Some(result) = &mut result
        {
            let (sum, count) = items
                .clone()
                .filter_map(|p| get(p).ece())
                .fold((0.0, 0_u64), |(sum, n), ece| (sum + ece, n + 1));
            result.ece = sum / count as f64;
        }
        result
    };
    let m = finish(&model, |p| &p.model);
    let b = finish(&market, |p| &p.market);
    ProbabilityReport {
        selected_rows: items.clone().map(|s| s.selected_rows).sum(),
        selected_markets: items.clone().filter(|s| s.selected_rows > 0).count() as u64,
        settled_markets: items.clone().filter(|s| s.model.rows > 0).count() as u64,
        pending_rows: items.clone().map(|s| s.pending_rows).sum(),
        non_binary_rows: items.clone().map(|s| s.non_binary_rows).sum(),
        paired_brier_advantage: m.as_ref().zip(b.as_ref()).map(|(m, b)| b.brier - m.brier),
        paired_log_loss_advantage: m
            .as_ref()
            .zip(b.as_ref())
            .map(|(m, b)| b.log_loss - m.log_loss),
        model: m,
        market: b,
        raw: finish(&raw, |p| &p.raw),
        raw_common_model: finish(&raw_model, |p| &p.raw_common_model),
        raw_common_market: finish(&raw_market, |p| &p.raw_common_market),
        first_timestamp_ns: items.clone().filter_map(|p| p.first_timestamp_ns).min(),
        last_timestamp_ns: items.clone().filter_map(|p| p.last_timestamp_ns).max(),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Contribution {
    #[serde(default)]
    pub strategy: Option<StrategySpec>,
    #[serde(default)]
    pub model_input_digest: String,
    #[serde(default)]
    pub fee_policy: Option<ResolvedFeePolicy>,
    pub identity: Identity,
    pub probabilities: Vec<ProbabilitySums>,
    pub ev: Vec<Vec<crate::edge_ev::EvSums>>,
    pub incomplete: Vec<String>,
    pub input_digest: String,
}
pub fn contribute(data: &MarketData, config: &EvaluationConfig) -> Result<Contribution> {
    Ok(contribute_partitioned(data, config, false)?.remove(0).1)
}
/// 前N计数贯穿整个市场，只有选样后才按小时拆分。
pub fn contribute_hours(
    data: &MarketData,
    config: &EvaluationConfig,
) -> Result<Vec<(i64, Contribution)>> {
    contribute_partitioned(data, config, true)
}
fn contribute_partitioned(
    data: &MarketData,
    config: &EvaluationConfig,
    hourly: bool,
) -> Result<Vec<(i64, Contribution)>> {
    data.validate()?;
    let mut candidate_market = data.market.clone();
    if let Some(strategy) = &config.candidate_strategy {
        candidate_market.strategy = strategy.clone();
        candidate_market.strategy_windows = None;
    }
    let empty = || {
        (
            vec![ProbabilitySums::default(); config.selections.len()],
            vec![
                vec![crate::edge_ev::EvSums::default(); config.delays_ms.len()];
                config.selections.len()
            ],
        )
    };
    let mut partitions = BTreeMap::new();
    if !hourly {
        partitions.insert(0, empty());
    }
    let mut seen = vec![0usize; config.selections.len()];
    let settlement = data.settlement.as_ref().filter(|s| s.finalised);
    let fee_rule = FeeRule::for_market(&data.market, config.fee.as_ref());
    let fee_policy = FeeRule::resolve(&data.market, config.fee.as_ref());
    for sample in data
        .samples
        .iter()
        .filter(|_| config.query.matches_market(&data.market))
    {
        let g = model_signal(sample, config.edge_policy);
        let candidate = signal(&candidate_market, sample);
        // 每行的对数损失与五组价格只计算一次，前 N 和两种权重共用。
        let row_scores = |directional: bool, g: Signal| {
            settlement.and_then(Settlement::binary).map(|yes| {
                let (p, raw, mid, y) = if directional {
                    (
                        g.probability,
                        g.raw_probability,
                        g.market_probability,
                        if g.outcome == pm_contracts::Outcome::Yes {
                            yes
                        } else {
                            1.0 - yes
                        },
                    )
                } else {
                    (
                        sample.fair,
                        sample.raw_fair,
                        (sample.bid + sample.ask) / 2.0,
                        yes,
                    )
                };
                (
                    crate::probability::Observation::new(p, y, config.log_loss_epsilon),
                    crate::probability::Observation::new(mid, y, config.log_loss_epsilon),
                    raw.map(|p| {
                        crate::probability::Observation::new(p, y, config.log_loss_epsilon)
                    }),
                )
            })
        };
        let global = row_scores(false, g);
        let directional = row_scores(true, g);
        let candidate_scores = row_scores(true, candidate);
        let make_ev = |g: Signal| {
            let y = settlement.map(|s| {
                if g.outcome == pm_contracts::Outcome::Yes {
                    s.yes_value
                } else {
                    1.0 - s.yes_value
                }
            });
            let zero = crate::edge_ev::cost_at(data, sample, g, 0, config.max_quote_age_ms);
            config
                .delays_ms
                .iter()
                .map(|&delay| {
                    let mut e = crate::edge_ev::EvSums::default();
                    match crate::edge_ev::cost_at(data, sample, g, delay, config.max_quote_age_ms) {
                        Ok(c) => {
                            if let Ok(z) = zero {
                                e.pairs = 1;
                                e.paired_loss = c - z;
                            }
                            if let Some(y) = y {
                                e.realised = 1;
                                e.gross = y - c;
                                e.gross_rows = 1;
                                e.notional = c;
                                e.binary_fee_base = c * (1.0 - c);
                                if let Ok(z) = zero {
                                    e.paired_realised = 1;
                                    e.paired_gross_zero = y - z;
                                    e.paired_gross = y - c;
                                }
                                e.edge = g.edge;
                                e.error = y - g.probability;
                                if let Some(base) = FeeRule::predict_fee_base(c, y) {
                                    e.predict_fee_base = base;
                                    e.predict_fee_rows = 1;
                                }
                                if let Some(fee) = &fee_rule {
                                    e.apply_fee_rule(Some(fee));
                                }
                            }
                        }
                        Err(reason) => {
                            e.missing.insert(reason.into(), 1);
                        }
                    }
                    e
                })
                .collect::<Vec<_>>()
        };
        let row_ev = make_ev(g);
        let candidate_ev = make_ev(candidate);
        for (i, s) in config.selections.iter().enumerate() {
            let is_candidate = matches!(s.condition, Condition::Candidate);
            let g = if is_candidate { candidate } else { g };
            if !config.query.matches_sample(&data.market, sample, g) {
                continue;
            }
            if s.first.is_some_and(|n| seen[i] >= n) {
                continue;
            }
            let matches = match s.condition {
                Condition::All => true,
                Condition::Candidate => g.candidate,
                Condition::AtLeast { edge } => g.confirmed_edge.is_some_and(|e| e >= edge - 1e-12),
                Condition::Between {
                    low,
                    high,
                    inclusive_high,
                } => g
                    .confirmed_edge
                    .is_some_and(|e| e >= low && (e < high || inclusive_high && e <= high)),
            };
            if !matches {
                continue;
            }
            seen[i] += 1;
            if config
                .query
                .window
                .is_some_and(|w| !w.contains(sample.timestamp_ns))
            {
                continue;
            }
            let hour = if hourly {
                sample.timestamp_ns.div_euclid(crate::incremental::HOUR) * crate::incremental::HOUR
            } else {
                0
            };
            let (probabilities, ev) = partitions.entry(hour).or_insert_with(&empty);
            let p = &mut probabilities[i];
            p.selected_rows += 1;
            p.first_timestamp_ns.get_or_insert(sample.timestamp_ns);
            p.last_timestamp_ns = Some(sample.timestamp_ns);
            if settlement.is_none() {
                p.pending_rows += 1;
            } else if let Some((model, market, raw)) = if matches!(s.condition, Condition::All) {
                global
            } else {
                if is_candidate {
                    candidate_scores
                } else {
                    directional
                }
            } {
                p.model.observe_scored(model);
                p.market.observe_scored(market);
                if let Some(raw) = raw {
                    p.raw.observe_scored(raw);
                    p.raw_common_model.observe_scored(model);
                    p.raw_common_market.observe_scored(market);
                }
            } else {
                p.non_binary_rows += 1;
            }
            for (out, row) in
                ev[i]
                    .iter_mut()
                    .zip(if is_candidate { &candidate_ev } else { &row_ev })
            {
                out.merge(row);
            }
        }
    }
    let mut independent = data.clone();
    independent.market.identity.parameter_version.clear();
    independent.market.strategy = StrategySpec::ModelOnly;
    independent.market.strategy_windows = None;
    independent.settlement = None;
    let mut identity = data.market.identity.clone();
    if config.candidate_strategy.is_some() {
        identity.parameter_version = storage::fingerprint(&candidate_market.strategy)?;
    }
    let model_digest = storage::fingerprint(&(
        storage::fingerprint(&independent)?,
        settlement,
        config.query.window,
    ))?;
    let mut neutral = data.clone();
    neutral.settlement = None;
    let input_digest = storage::fingerprint(&(
        storage::fingerprint(&neutral)?,
        settlement,
        config.query.window,
    ))?;
    Ok(partitions
        .into_iter()
        .map(|(hour, (probabilities, ev))| {
            (
                hour,
                Contribution {
                    strategy: Some(candidate_market.strategy.clone()),
                    model_input_digest: model_digest.clone(),
                    fee_policy: fee_policy.clone(),
                    identity: identity.clone(),
                    probabilities,
                    ev,
                    incomplete: data.incomplete_reasons.clone(),
                    input_digest: input_digest.clone(),
                },
            )
        })
        .collect())
}
pub fn finish(mut contributions: Vec<Contribution>, config: &EvaluationConfig) -> Result<Report> {
    config.validate()?;
    for contribution in &mut contributions {
        let policy = config
            .fee
            .as_ref()
            .map(|rule| ResolvedFeePolicy {
                rule: rule.clone(),
                source: FeeSource::ExplicitResearch,
            })
            .or_else(|| contribution.fee_policy.clone());
        if let Some(policy) = &policy {
            for row in contribution.ev.iter_mut().flatten() {
                row.apply_fee_rule(Some(&policy.rule));
            }
        }
        contribution.fee_policy = policy;
    }
    // 数据目录、并行完成顺序不应改变浮点累计或 Bootstrap 的市场索引。
    contributions.sort_by(|a, b| a.identity.cmp(&b.identity));
    let mut groups: BTreeMap<(GroupScope, Identity), Vec<&Contribution>> = BTreeMap::new();
    let mut model_markets = BTreeMap::new();
    let mut incomplete = BTreeMap::new();
    let mut identities = BTreeMap::new();
    let mut digests = vec![];
    for c in &contributions {
        if let Some(digest) = identities.insert(c.identity.clone(), c.model_input_digest.clone()) {
            // 覆盖候选策略后，多个源参数版本可能指向同一份模型输入。
            ensure!(
                config.candidate_strategy.is_some() && digest == c.model_input_digest,
                "重复市场贡献或模型输入冲突"
            );
            continue;
        }
        ensure!(
            c.probabilities.len() == config.selections.len()
                && c.ev.len() == config.selections.len()
                && c.ev.iter().all(|v| v.len() == config.delays_ms.len()),
            "贡献配置不匹配"
        );
        let mut key = c.identity.clone();
        key.slug.clear();
        if !c.incomplete.is_empty() {
            incomplete.insert(
                format!("{}:{}", c.identity.run_id, c.identity.slug),
                c.incomplete.clone(),
            );
        }
        digests.push((c.identity.clone(), c.input_digest.clone()));
        if config.separate_strategy_groups {
            let mut model_key = key.clone();
            model_key.parameter_version.clear();
            let duplicate_key = (model_key.clone(), c.identity.slug.clone());
            if let Some(digest) = model_markets.insert(duplicate_key, c.model_input_digest.clone())
            {
                ensure!(
                    digest == c.model_input_digest,
                    "同一运行的模型市场内容冲突，不能合并策略版本"
                );
            } else {
                groups
                    .entry((GroupScope::Model, model_key))
                    .or_default()
                    .push(c);
            }
            groups
                .entry((GroupScope::Strategy, key))
                .or_default()
                .push(c);
        } else {
            groups.entry((GroupScope::Legacy, key)).or_default().push(c);
        }
    }
    digests.sort();
    let groups = groups
        .into_iter()
        .filter(|((scope, _), _)| {
            config.selections.iter().any(|s| {
                *scope == GroupScope::Legacy
                    || matches!(s.condition, Condition::Candidate)
                        == (*scope == GroupScope::Strategy)
            })
        })
        .map(|((scope, identity), mut markets)| {
            if scope == GroupScope::Model {
                markets.sort_by(|a, b| a.identity.slug.cmp(&b.identity.slug));
            }
            let indices: Vec<_> = config
                .selections
                .iter()
                .enumerate()
                .filter(|(_, s)| {
                    scope == GroupScope::Legacy
                        || matches!(s.condition, Condition::Candidate)
                            == (scope == GroupScope::Strategy)
                })
                .map(|(i, _)| i)
                .collect();
            let intervals = crate::uncertainty::selected_cells(&markets, config, &indices);
            let mut fee_policies: Vec<FeePolicyUsage> = Vec::new();
            let mut fee_unavailable_markets = 0;
            for market in &markets {
                if let Some(policy) = &market.fee_policy {
                    let id = policy.rule.policy_id();
                    if let Some(usage) = fee_policies
                        .iter_mut()
                        .find(|usage| usage.rule.policy_id() == id && usage.source == policy.source)
                    {
                        usage.market_count += 1;
                    } else {
                        fee_policies.push(FeePolicyUsage {
                            rule: policy.rule.clone(),
                            source: policy.source,
                            assumed: policy.source == FeeSource::ExplicitResearch,
                            rounding_version: "research_f64_no_token_rounding_v1".into(),
                            market_count: 1,
                        });
                    }
                } else {
                    fee_unavailable_markets += 1;
                }
            }
            GroupReport {
                scope,
                strategy: (scope != GroupScope::Model)
                    .then(|| markets[0].strategy.clone())
                    .flatten(),
                market_count: markets.len(),
                fee_policies,
                fee_unavailable_markets,
                identity,
                cells: indices
                    .iter()
                    .zip(intervals)
                    .map(|(&i, interval)| Cell {
                        uncertainty: Some(interval),
                        selection: config.selections[i].clone(),
                        probability: aggregate_probability_refs(
                            markets.iter().map(|m| &m.probabilities[i]),
                            config.selections[i].weighting,
                        ),
                        edge_ev: config
                            .delays_ms
                            .iter()
                            .enumerate()
                            .map(|(j, &delay)| {
                                crate::edge_ev::aggregate_refs(
                                    markets.iter().map(|m| &m.ev[i][j]),
                                    config.selections[i].weighting,
                                    delay,
                                    config.fee.is_some(),
                                )
                            })
                            .collect(),
                    })
                    .collect(),
            }
        })
        .collect();
    Ok(Report {
        schema_version: 1,
        evaluation_version: storage::fingerprint(&("evaluation-v6-slug-ece", config, digests))?,
        config: config.clone(),
        groups,
        incomplete_markets: incomplete,
    })
}
pub fn evaluate<'a>(
    markets: impl IntoIterator<Item = &'a MarketData>,
    config: &EvaluationConfig,
) -> Result<Report> {
    config.validate()?;
    finish(
        markets
            .into_iter()
            .filter(|d| config.query.matches_market(&d.market))
            .map(|d| contribute(d, config))
            .collect::<Result<_>>()?,
        config,
    )
}
