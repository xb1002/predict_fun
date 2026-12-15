//! 不保存原始样本的市场/小时贡献；结算及窗口变化只组合这些摘要。
use crate::{
    edge_ev::EvSums,
    probability::ScoreSums,
    reports::{self, Contribution, EvaluationConfig, ProbabilitySums},
    samples::{Market, MarketData, Selection, Settlement, Weighting},
    storage,
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

pub const HOUR: i64 = 3_600_000_000_000;
pub const VERSION: &str = "hour-contributions-v5-fee-policy-bases";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HourContribution {
    pub hour: i64,
    pub pending: Contribution,
    pub yes: Contribution,
    pub no: Contribution,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Prepared {
    pub version: String,
    pub config: EvaluationConfig,
    pub market: Market,
    pub input_digest: String,
    pub model_input_digest: String,
    pub incomplete: Vec<String>,
    pub hours: Vec<HourContribution>,
}

/// 权重和区间估计是汇总设置；前N及过滤条件仍属于基础选样规则。
pub fn kernel(config: &EvaluationConfig) -> EvaluationConfig {
    let mut c = config.clone();
    c.query.window = None;
    c.bootstrap_repeats = 0;
    c.bootstrap_seed = 0;
    c.separate_strategy_groups = false;
    for s in &mut c.selections {
        s.weighting = Weighting::Row;
    }
    c.selections
        .sort_by_key(|s| serde_json::to_string(s).expect("valid selection"));
    c.selections.dedup();
    c.delays_ms.sort_unstable();
    c
}

pub fn prepare(data: &MarketData, config: &EvaluationConfig) -> Result<Prepared> {
    config.validate()?;
    data.validate()?;
    let config = kernel(config);
    let mut neutral = data.clone();
    neutral.settlement = None;
    let input_digest = storage::fingerprint(&neutral)?;
    let mut model = neutral.clone();
    model.market.identity.parameter_version.clear();
    model.market.strategy = Default::default();
    model.market.strategy_windows = None;
    let model_input_digest = storage::fingerprint(&model)?;
    let pending = reports::contribute_hours(&neutral, &config)?;
    neutral.settlement = Some(Settlement {
        revision: 0,
        confirmed_at_ns: 0,
        yes_value: 1.0,
        finalised: true,
        source: "summary_projection".into(),
    });
    let yes = reports::contribute_hours(&neutral, &config)?;
    neutral.settlement.as_mut().unwrap().yes_value = 0.0;
    let no = reports::contribute_hours(&neutral, &config)?;
    let hours = pending
        .into_iter()
        .zip(yes)
        .zip(no)
        .map(|(((hour, pending), (yh, yes)), (nh, no))| {
            assert_eq!((hour, hour), (yh, nh));
            HourContribution {
                hour,
                pending,
                yes,
                no,
            }
        })
        .collect();
    Ok(Prepared {
        version: VERSION.into(),
        config,
        market: data.market.clone(),
        input_digest,
        model_input_digest,
        incomplete: data.incomplete_reasons.clone(),
        hours,
    })
}

fn merge_probability(out: &mut ProbabilitySums, p: &ProbabilitySums) {
    out.selected_rows += p.selected_rows;
    out.pending_rows += p.pending_rows;
    out.non_binary_rows += p.non_binary_rows;
    out.model.merge(&p.model, 1.0);
    out.market.merge(&p.market, 1.0);
    out.raw.merge(&p.raw, 1.0);
    out.raw_common_model.merge(&p.raw_common_model, 1.0);
    out.raw_common_market.merge(&p.raw_common_market, 1.0);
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

impl Prepared {
    /// 支持请求已保存选样/延迟的子集；不需要重新读取fair。
    pub fn project(
        &self,
        config: &EvaluationConfig,
        label: Option<&Settlement>,
    ) -> Result<Contribution> {
        config.validate()?;
        ensure!(self.version == VERSION, "贡献内核版本不匹配");
        let requested = kernel(config);
        let mut comparable = requested.clone();
        comparable.selections = self.config.selections.clone();
        comparable.delays_ms = self.config.delays_ms.clone();
        ensure!(comparable == self.config, "贡献过滤/报价规则不匹配");
        if let Some(w) = config.query.window {
            ensure!(
                w.start_ns % HOUR == 0 && w.end_ns % HOUR == 0,
                "贡献窗口必须是整小时[S,E)"
            );
        }
        if let Some(s) = label {
            ensure!(
                (0.0..=1.0).contains(&s.yes_value) && !s.source.is_empty(),
                "无效结算"
            );
        }
        let selection_indices = config
            .selections
            .iter()
            .map(|s| {
                let s = Selection {
                    weighting: Weighting::Row,
                    ..s.clone()
                };
                self.config
                    .selections
                    .iter()
                    .position(|v| v == &s)
                    .ok_or_else(|| anyhow::anyhow!("选样未预计算"))
            })
            .collect::<Result<Vec<_>>>()?;
        let delay_indices = config
            .delays_ms
            .iter()
            .map(|d| {
                self.config
                    .delays_ms
                    .iter()
                    .position(|v| v == d)
                    .ok_or_else(|| anyhow::anyhow!("延迟未预计算"))
            })
            .collect::<Result<Vec<_>>>()?;
        let label = label.filter(|s| s.finalised);
        let mut probabilities = vec![ProbabilitySums::default(); config.selections.len()];
        let mut ev = vec![vec![EvSums::default(); config.delays_ms.len()]; config.selections.len()];
        for h in &self.hours {
            if config.query.window.is_some_and(|w| !w.contains(h.hour)) {
                continue;
            }
            let source = match label.map(|s| s.yes_value) {
                None => &h.pending,
                Some(1.0) => &h.yes,
                Some(_) => &h.no,
            };
            for (out, &index) in selection_indices.iter().enumerate() {
                let mut p = source.probabilities[index].clone();
                if label.is_some_and(|s| s.binary().is_none()) {
                    p.non_binary_rows = p.selected_rows;
                    p.pending_rows = 0;
                    p.model = ScoreSums::default();
                    p.market = ScoreSums::default();
                    p.raw = ScoreSums::default();
                    p.raw_common_model = ScoreSums::default();
                    p.raw_common_market = ScoreSums::default();
                }
                merge_probability(&mut probabilities[out], &p);
                for (d, &di) in delay_indices.iter().enumerate() {
                    let mut e = source.ev[index][di].clone();
                    if let Some(s) = label.filter(|s| s.binary().is_none()) {
                        let yes = &h.yes.ev[index][di];
                        // EV对于结算值是线性的；概率损失只接受二元标签。
                        e.gross += s.yes_value * (yes.gross - e.gross);
                        e.net += s.yes_value * (yes.net - e.net);
                        e.predict_fee_base +=
                            s.yes_value * (yes.predict_fee_base - e.predict_fee_base);
                        e.error += s.yes_value * (yes.error - e.error);
                        e.paired_gross_zero +=
                            s.yes_value * (yes.paired_gross_zero - e.paired_gross_zero);
                        e.paired_gross += s.yes_value * (yes.paired_gross - e.paired_gross);
                    }
                    ev[out][d].merge(&e);
                }
            }
        }
        let mut identity = self.market.identity.clone();
        if let Some(strategy) = &config.candidate_strategy {
            identity.parameter_version = storage::fingerprint(strategy)?;
        }
        Ok(Contribution {
            strategy: Some(
                config
                    .candidate_strategy
                    .as_ref()
                    .unwrap_or(&self.market.strategy)
                    .clone(),
            ),
            fee_policy: crate::reports::FeeRule::resolve(&self.market, config.fee.as_ref()),
            identity,
            probabilities,
            ev,
            incomplete: self.incomplete.clone(),
            input_digest: storage::fingerprint(&(&self.input_digest, label, config.query.window))?,
            model_input_digest: storage::fingerprint(&(
                &self.model_input_digest,
                label,
                config.query.window,
            ))?,
        })
    }
}
