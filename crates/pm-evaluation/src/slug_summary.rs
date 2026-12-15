//! 监控专用的已结算 slug 摘要。只保存页面需要的统计，不保存原始行或结算假设。
//!
//! `project` 复用旧聚合器的内部类型；对外发布必须经过 `public_report`，
//! 以免旧结构中未维护的字段被误读为真实的零值。
use crate::{
    edge_ev::EvSums,
    incremental::HOUR,
    probability::ScoreSums,
    reports::{self, Contribution, EvaluationConfig, FeeRule, ProbabilitySums, Report},
    samples::{
        Condition, EdgePolicy, Identity, MarketData, Query, Selection, StrategySpec, Weighting,
    },
    storage,
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// 仅用于校验持久化派生数据结构，不是供用户选择的评价版本。
pub const SCHEMA: u32 = 5;
const FIRST: [Option<usize>; 5] = [Some(1), Some(10), Some(30), Some(50), None];

/// 中性评价不携带任何可执行策略参数。
pub fn model_strategy_basis() -> StrategySpec {
    StrategySpec::ModelOnly
}

pub fn default_config() -> EvaluationConfig {
    let mut config = EvaluationConfig {
        selections: vec![Selection {
            condition: Condition::All,
            first: None,
            weighting: Weighting::Row,
        }],
        ..Default::default()
    };
    for threshold in 0..=40 {
        for first in FIRST {
            config.selections.push(Selection {
                condition: Condition::AtLeast {
                    edge: f64::from(threshold) / 100.0,
                },
                first,
                weighting: Weighting::Row,
            });
        }
    }
    config
}

fn validate_rules(config: &EvaluationConfig) -> Result<()> {
    config.validate()?;
    ensure!(
        config.edge_policy == EdgePolicy::ConfirmRaw
            && config.max_quote_age_ms == 5000
            && config.log_loss_epsilon == 1e-15
            && config.candidate_strategy.is_none(),
        "slug 摘要只支持 Raw 确认及 5s 报价有效期"
    );
    let q = &config.query;
    ensure!(
        q.outcome.is_none()
            && q.remaining_seconds.is_none()
            && q.probability.is_none()
            && q.spread.is_none()
            && q.max_spot_age_ms.is_none()
            && q.max_book_age_ms.is_none(),
        "slug 摘要不支持未预计算的逐行过滤条件"
    );
    Ok(())
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct LossSums {
    brier: f64,
    log_loss: f64,
}
impl LossSums {
    fn from_scores(s: &ScoreSums) -> Self {
        Self {
            brier: s.brier,
            log_loss: s.log_loss,
        }
    }
    fn scores(&self, rows: u64) -> ScoreSums {
        ScoreSums {
            rows,
            weight: rows as f64,
            brier: self.brier,
            log_loss: self.log_loss,
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Scores {
    All {
        model: Box<ScoreSums>,
        market: Box<ScoreSums>,
    },
    Edge {
        model: LossSums,
        market: LossSums,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Probability {
    selected_rows: u64,
    pending_rows: u64,
    non_binary_rows: u64,
    first_timestamp_ns: Option<i64>,
    last_timestamp_ns: Option<i64>,
    scores: Scores,
}
impl Probability {
    fn new(p: ProbabilitySums, all: bool) -> Self {
        let scores = if all {
            Scores::All {
                model: Box::new(p.model),
                market: Box::new(p.market),
            }
        } else {
            Scores::Edge {
                model: LossSums::from_scores(&p.model),
                market: LossSums::from_scores(&p.market),
            }
        };
        Self {
            selected_rows: p.selected_rows,
            pending_rows: p.pending_rows,
            non_binary_rows: p.non_binary_rows,
            first_timestamp_ns: p.first_timestamp_ns,
            last_timestamp_ns: p.last_timestamp_ns,
            scores,
        }
    }
    fn project(&self) -> ProbabilitySums {
        let n = self.selected_rows - self.pending_rows - self.non_binary_rows;
        let (model, market) = match &self.scores {
            Scores::All { model, market } => ((**model).clone(), (**market).clone()),
            Scores::Edge { model, market } => (model.scores(n), market.scores(n)),
        };
        ProbabilitySums {
            selected_rows: self.selected_rows,
            pending_rows: self.pending_rows,
            non_binary_rows: self.non_binary_rows,
            first_timestamp_ns: self.first_timestamp_ns,
            last_timestamp_ns: self.last_timestamp_ns,
            model,
            market,
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Ev {
    #[serde(default)]
    gross_rows: u64,
    realised: u64,
    gross: f64,
    #[serde(default)]
    net: f64,
    #[serde(default)]
    net_rows: u64,
    #[serde(default)]
    share_fee: bool,
    #[serde(default)]
    notional: f64,
    #[serde(default)]
    binary_fee_base: f64,
    #[serde(default)]
    predict_fee_base: f64,
    #[serde(default)]
    predict_fee_rows: u64,
    pairs: u64,
    paired_loss: f64,
    #[serde(default)]
    paired_realised: u64,
    #[serde(default)]
    paired_gross_zero: f64,
    #[serde(default)]
    paired_gross: f64,
    missing: BTreeMap<String, u64>,
}
impl Ev {
    fn new(e: EvSums) -> Self {
        Self {
            gross_rows: e.gross_rows,
            realised: e.realised,
            gross: e.gross,
            net: e.net,
            net_rows: e.net_rows,
            share_fee: e.share_fee,
            notional: e.notional,
            binary_fee_base: e.binary_fee_base,
            predict_fee_base: e.predict_fee_base,
            predict_fee_rows: e.predict_fee_rows,
            pairs: e.pairs,
            paired_loss: e.paired_loss,
            paired_realised: e.paired_realised,
            paired_gross_zero: e.paired_gross_zero,
            paired_gross: e.paired_gross,
            missing: e.missing,
        }
    }
    fn project(&self) -> EvSums {
        EvSums {
            gross_rows: self.gross_rows,
            realised: self.realised,
            gross: self.gross,
            net: self.net,
            net_rows: self.net_rows,
            share_fee: self.share_fee,
            notional: self.notional,
            binary_fee_base: self.binary_fee_base,
            predict_fee_base: self.predict_fee_base,
            predict_fee_rows: self.predict_fee_rows,
            pairs: self.pairs,
            paired_loss: self.paired_loss,
            paired_realised: self.paired_realised,
            paired_gross_zero: self.paired_gross_zero,
            paired_gross: self.paired_gross,
            missing: self.missing.clone(),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Hour {
    hour_ns: i64,
    probabilities: Vec<Probability>,
    // All 不展示 EV；这里从第一个 Edge 组合开始存储。
    edge_ev: Vec<Vec<Ev>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Prepared {
    pub schema: u32,
    pub identity: Identity,
    pub incomplete: Vec<String>,
    pub input_digest: String,
    pub model_input_digest: String,
    #[serde(default)]
    pub fee_policy: Option<String>,
    #[serde(default)]
    pub fee_rule: Option<FeeRule>,
    #[serde(default)]
    pub fee_source: Option<reports::FeeSource>,
    hours: Vec<Hour>,
}

pub fn prepare(data: &MarketData, config: &EvaluationConfig) -> Result<Prepared> {
    validate_rules(config)?;
    ensure!(
        data.settlement.as_ref().is_some_and(|s| s.finalised),
        "只有取得最终结算结果的 slug 才能发布评价摘要"
    );
    let mut basis = default_config();
    basis.historical_sample_interval_ms = config.historical_sample_interval_ms;
    basis.query = Query::default();
    basis.bootstrap_repeats = 0;
    basis.fee = None;
    // 一次逐行计算；不再分别计算待结算、YES 与 NO 三套假设。
    let contributions = reports::contribute_hours(data, &basis)?;
    let mut identity = data.market.identity.clone();
    identity.parameter_version.clear();
    let input_digest = storage::fingerprint(data)?;
    let mut model_input = data.clone();
    model_input.market.identity.parameter_version.clear();
    model_input.market.strategy = model_strategy_basis();
    model_input.market.strategy_windows = None;
    let model_input_digest = storage::fingerprint(&model_input)?;

    let hours = contributions
        .into_iter()
        .map(|(hour_ns, contribution)| Hour {
            hour_ns,
            probabilities: contribution
                .probabilities
                .into_iter()
                .enumerate()
                .map(|(i, p)| Probability::new(p, i == 0))
                .collect(),
            edge_ev: contribution
                .ev
                .into_iter()
                .skip(1)
                .map(|row| row.into_iter().map(Ev::new).collect())
                .collect(),
        })
        .collect();
    Ok(Prepared {
        schema: SCHEMA,
        identity,
        incomplete: data.incomplete_reasons.clone(),
        input_digest,
        model_input_digest,
        fee_policy: None,
        fee_rule: None,
        fee_source: None,
        hours,
    })
}

impl Prepared {
    /// 窗口、权重、门槛和前 N 只筛选已保存的摘要，不读取 fair 或报价。
    pub fn project(&self, config: &EvaluationConfig) -> Result<Contribution> {
        validate_rules(config)?;
        // 升级后仍展示上一份已发布摘要；旧摘要未记录的配对 EV 保持不可用，后台再增量替换。
        ensure!((1..=SCHEMA).contains(&self.schema), "slug 摘要结构不兼容");
        if let Some(w) = config.query.window {
            ensure!(
                w.start_ns % HOUR == 0 && w.end_ns % HOUR == 0,
                "slug 摘要窗口必须为整小时 [S,E)"
            );
        }
        let basis = default_config();
        let selections = config
            .selections
            .iter()
            .map(|selection| {
                let row = Selection {
                    weighting: Weighting::Row,
                    ..selection.clone()
                };
                basis
                    .selections
                    .iter()
                    .position(|s| *s == row)
                    .ok_or_else(|| anyhow::anyhow!("请求了未保存的选样规则"))
            })
            .collect::<Result<Vec<_>>>()?;
        let delays = config
            .delays_ms
            .iter()
            .map(|delay| {
                basis
                    .delays_ms
                    .iter()
                    .position(|d| d == delay)
                    .ok_or_else(|| anyhow::anyhow!("请求了未保存的延迟"))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut probabilities = vec![ProbabilitySums::default(); selections.len()];
        let mut ev = vec![vec![EvSums::default(); delays.len()]; selections.len()];
        let matches_identity = [
            (&config.query.run_id, &self.identity.run_id),
            (&config.query.model_version, &self.identity.model_version),
            (&config.query.sampling, &self.identity.sampling),
        ]
        .into_iter()
        .all(|(filter, value)| filter.as_ref().is_none_or(|f| f == value));
        ensure!(
            config.query.parameter_version.is_none(),
            "模型评价不按交易参数重复分组"
        );
        let fee_policy = config.fee.as_ref().map(|rule| reports::ResolvedFeePolicy {
            rule: rule.clone(),
            source: reports::FeeSource::ExplicitResearch,
        });
        if matches_identity {
            for hour in &self.hours {
                if config
                    .query
                    .window
                    .is_some_and(|w| !w.contains(hour.hour_ns))
                {
                    continue;
                }
                for (i, &source) in selections.iter().enumerate() {
                    let p = hour.probabilities[source].project();
                    merge_probability(&mut probabilities[i], &p);
                    if source > 0 {
                        for (d, &delay) in delays.iter().enumerate() {
                            let stored = &hour.edge_ev[source - 1][delay];
                            let mut projected = stored.project();
                            if self.schema >= SCHEMA {
                                projected.apply_fee_rule(fee_policy.as_ref().map(|p| &p.rule));
                            } else {
                                projected.gross_rows = 0;
                                projected.apply_fee_rule(None);
                            }
                            ev[i][d].merge(&projected);
                        }
                    }
                }
            }
        }
        Ok(Contribution {
            strategy: None,
            fee_policy,
            identity: self.identity.clone(),
            probabilities,
            ev,
            incomplete: self.incomplete.clone(),
            input_digest: storage::fingerprint(&(&self.input_digest, config.query.window))?,
            model_input_digest: storage::fingerprint(&(
                &self.model_input_digest,
                config.query.window,
            ))?,
        })
    }
}

fn merge_probability(out: &mut ProbabilitySums, p: &ProbabilitySums) {
    out.selected_rows += p.selected_rows;
    out.pending_rows += p.pending_rows;
    out.non_binary_rows += p.non_binary_rows;
    out.model.merge(&p.model, 1.0);
    out.market.merge(&p.market, 1.0);
    out.first_timestamp_ns = out
        .first_timestamp_ns
        .into_iter()
        .chain(p.first_timestamp_ns)
        .min();
    out.last_timestamp_ns = out
        .last_timestamp_ns
        .into_iter()
        .chain(p.last_timestamp_ns)
        .max();
}

/// 旧报告的未计算字段必须显式为 null，不能把内部占位值当成观测值发布。
pub fn public_report(report: &Report) -> Result<Value> {
    let mut result = serde_json::to_value(report)?;
    for group in result["groups"].as_array_mut().unwrap() {
        for cell in group["cells"].as_array_mut().unwrap() {
            let all = cell["selection"]["condition"]["kind"] == "all";
            let probability = cell["probability"].as_object_mut().unwrap();
            for key in ["raw", "raw_common_model", "raw_common_market"] {
                probability.remove(key);
            }
            if !all {
                for key in ["model", "market"] {
                    if let Some(scores) = probability[key].as_object_mut() {
                        for key in ["ece", "mean_probability", "frequency", "clipped"] {
                            scores.insert(key.into(), Value::Null);
                        }
                        scores.insert("calibration".into(), Value::Null);
                    }
                }
            }
            if all {
                cell["edge_ev"] = serde_json::json!([]);
                if cell["uncertainty"].is_object() {
                    cell["uncertainty"]["delays"] = serde_json::json!([]);
                }
            } else {
                for ev in cell["edge_ev"].as_array_mut().unwrap() {
                    for key in ["mean_signal_edge", "mean_prediction_error"] {
                        ev[key] = Value::Null;
                    }
                }
            }
        }
    }
    Ok(result)
}
