use crate::{
    Result,
    ingest::{MarketEntry, Store, decode_pricing_market, execution_candidate_strategy},
};
use anyhow::{Context, ensure};

use pm_evaluation::{
    samples::*,
    trading::{self, TradingReport},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct OrderDetail {
    pub client_order_id: String,
    pub decision_id: Option<String>,
    pub first_stage_ns: i64,
    pub stages: BTreeMap<String, i64>,
    pub quantity: Option<f64>,
    pub filled_quantity: Option<f64>,
    pub status: Option<String>,
    pub adverse_slippage: Option<f64>,
    pub latency: Value,
    pub quality: Value,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ExecutionReport {
    pub identity: Identity,
    pub decision_rows: u64,
    pub candidate_rows: u64,
    pub intent_rows: u64,
    #[serde(default)]
    pub intent_count: u64,
    #[serde(default)]
    pub intent_source: String,
    #[serde(default)]
    pub sampled_no_trade_reasons: BTreeMap<String, u64>,
    pub stage_orders: BTreeMap<String, u64>,
    pub blocked_reasons: BTreeMap<String, u64>,
    pub quantity_fill_ratio: Option<f64>,
    pub order_equal_adverse_slippage: Option<f64>,
    pub markouts: BTreeMap<String, (u64, u64, Option<f64>)>,
    pub orders: Vec<OrderDetail>,
    pub trading: TradingReport,
    pub fee_unavailable_fills: usize,
    pub unconverted_fee_currencies: BTreeSet<String>,
    pub timing_semantics: String,
}

pub fn evaluate(store: &Store, entry: &MarketEntry, query: &Query) -> Result<ExecutionReport> {
    let data = decode_pricing_market(store, entry)?;
    evaluate_normalized(store, entry, &data, query)
}

/// 复用已经归一化的决策与结算；执行统计仍读取完整的信号和订单事实。
pub fn evaluate_normalized(
    store: &Store,
    entry: &MarketEntry,
    data: &MarketData,
    query: &Query,
) -> Result<ExecutionReport> {
    let in_window = |t| query.window.is_none_or(|w| w.contains(t));
    let mut decisions = 0;
    let mut candidates = 0;
    let mut intents = 0;
    let mut intent_count = 0;
    let metadata = &store.state.runs[&entry.market.identity.run_id];
    let independent_signals = matches!(
        metadata["signal_recording"].as_str(),
        Some("order_signal" | "order_dispatch")
    );
    let candidate_market = execution_candidate_strategy(metadata)?.map(|strategy| Market {
        strategy,
        ..entry.market.clone()
    });
    let mut sampled_reasons = BTreeMap::new();
    for s in &data.samples {
        if !in_window(s.timestamp_ns) {
            continue;
        }
        decisions += 1;
        candidates += u64::from(
            candidate_market
                .as_ref()
                .is_some_and(|m| signal(m, s).candidate),
        );
        if !independent_signals {
            intents += u64::from(s.submitted_intents > 0);
            intent_count += s.submitted_intents as u64;
        }
        if let Some(r) = &s.no_trade_reason {
            *sampled_reasons.entry(r.clone()).or_default() += 1;
        }
    }
    evaluate_facts(
        store,
        entry,
        query,
        &DecisionSums {
            decisions,
            candidates,
            intents,
            intent_count,
            sampled_reasons,
        },
        data.settlement.as_ref(),
    )
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DecisionSums {
    pub decisions: u64,
    pub candidates: u64,
    pub intents: u64,
    pub intent_count: u64,
    pub sampled_reasons: BTreeMap<String, u64>,
}
impl DecisionSums {
    pub fn merge(&mut self, b: &Self) {
        self.decisions += b.decisions;
        self.candidates += b.candidates;
        self.intents += b.intents;
        self.intent_count += b.intent_count;
        for (k, v) in &b.sampled_reasons {
            *self.sampled_reasons.entry(k.clone()).or_default() += v;
        }
    }
}
/// 监控保留运行样本计数，不重新生成已移除的静态候选评价。
pub fn decision_hours(data: &MarketData) -> BTreeMap<i64, DecisionSums> {
    let mut hours = BTreeMap::<i64, DecisionSums>::new();
    for s in &data.samples {
        let h = hours
            .entry(
                s.timestamp_ns.div_euclid(pm_evaluation::incremental::HOUR)
                    * pm_evaluation::incremental::HOUR,
            )
            .or_default();
        h.decisions += 1;
        h.intents += u64::from(s.submitted_intents > 0);
        h.intent_count += s.submitted_intents as u64;
        if let Some(r) = &s.no_trade_reason {
            *h.sampled_reasons.entry(r.clone()).or_default() += 1;
        }
    }
    hours
}
/// 从完整信号/订单事实计算执行质量；公平价样本已在后台折叠为小时贡献。
pub fn evaluate_facts(
    store: &Store,
    entry: &MarketEntry,
    query: &Query,
    sums: &DecisionSums,
    settlement: Option<&Settlement>,
) -> Result<ExecutionReport> {
    ensure!(
        store.state.runs[&entry.market.identity.run_id]["economic_encoding"] == "auxiliary_v1",
        "missing Predict accounting metadata"
    );
    use crate::{auxiliary_trading::notional, live_trading::Ledger, valuation};
    let run_id = &entry.market.identity.run_id;
    let mut ledger = Ledger::default();
    ledger.ingest(&store.state.runs[run_id])?;
    let d = entry
        .market
        .definition
        .as_ref()
        .context("公共经济报告缺少市场定义")?;
    ledger.ingest(&serde_json::json!({"kind":"evaluation_market","run_id":run_id,"definition":d,"context":{
        "market_id":d.identity.native_market_id,"start_ns":d.start_ns,"expiry_ns":d.expiry_ns,
        "yes_instrument_id":d.outcomes[0].instrument_id,"no_instrument_id":d.outcomes[1].instrument_id}}))?;
    let mut accounts = store.account_journal(entry)?;
    accounts.sort_by_key(|r| r["data"]["sequence"].as_u64());
    for row in accounts {
        ledger.ingest(&row)?;
    }
    for row in store.execution_journal(entry)? {
        if matches!(
            row["kind"].as_str(),
            Some(
                "order_state"
                    | "fill_fact"
                    | "order_dispatch"
                    | "signal_gate"
                    | "order_signal"
                    | "cancel_requested"
            )
        ) {
            ledger.ingest(&row)?;
        }
    }
    let run = ledger.runs.get_mut(run_id).context("经济报告缺少运行")?;
    let label = settlement
        .filter(|s| s.finalised && query.window.is_none_or(|w| w.contains(s.confirmed_at_ns)));
    if let Some(s) = label {
        run.markets
            .get_mut(&entry.market.identity.slug)
            .context("经济报告市场不匹配")?
            .settlement = Some((s.confirmed_at_ns, s.yes_value));
    }
    let now = query.window.map(|w| w.end_ns).unwrap_or_else(|| {
        label.map_or(store.state.last_timestamp_ns.unwrap_or(d.expiry_ns), |s| {
            s.confirmed_at_ns
        })
    });
    let position = valuation::positions(run, now, 5_000_000_000).remove(0);
    let mut cash = 0.0;
    for f in run
        .fills
        .values()
        .filter_map(|f| f.economic.as_ref())
        .filter(|f| f.stage != pm_contracts::auxiliary::FillStage::Failed)
    {
        cash += notional(f)? * if f.side == "BUY" { -1.0 } else { 1.0 };
    }
    let mut stage_orders = BTreeMap::new();
    let orders = run
        .orders
        .values()
        .map(|o| {
            let stages = o
                .events
                .iter()
                .map(|e| (e.stage.clone(), e.timestamp_ns))
                .collect::<BTreeMap<_, _>>();
            for stage in stages.keys() {
                *stage_orders.entry(stage.clone()).or_default() += 1;
            }
            let filled = run
                .fills
                .values()
                .filter(|f| f.original.order_id == o.id)
                .try_fold(0.0, |sum, f| {
                    f.execution_amounts().map(|(gross, _)| sum + gross)
                })?;
            Ok(OrderDetail {
                client_order_id: o.id.clone(),
                decision_id: o.decision_id.clone(),
                first_stage_ns: o.created_ns,
                stages,
                quantity: o.quantity,
                filled_quantity: Some(filled),
                status: Some(o.status.clone()),
                ..Default::default()
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let requested: f64 = orders.iter().filter_map(|o| o.quantity).sum();
    let filled: f64 = orders.iter().filter_map(|o| o.filled_quantity).sum();
    let markets = vec![trading::TradeMarketReport {
        slug: entry.market.identity.slug.clone(),
        fill_count: position.fill_count as usize,
        quantity: position.bought_quantity + position.sold_quantity,
        cash_before_fees: cash,
        fee: position.fee,
        yes_quantity: position.yes_quantity,
        no_quantity: position.no_quantity,
        gross_settlement_pnl: label.and(position.realised_gross),
        net_settlement_pnl: label.and(position.realised_net),
        settlement_timestamp_ns: label.map(|s| s.confirmed_at_ns),
    }];
    Ok(ExecutionReport{identity:entry.market.identity.clone(),decision_rows:sums.decisions,candidate_rows:sums.candidates,intent_rows:run.signals.len() as u64,intent_count:run.signals.values().map(|s|s.intents.len() as u64).sum(),intent_source:if run.signal_recording == "order_dispatch" {"order_dispatch"} else {"order_signal"}.into(),sampled_no_trade_reasons:sums.sampled_reasons.clone(),stage_orders,
        blocked_reasons:run.gates.values().fold(BTreeMap::new(),|mut m,g|{*m.entry(g.reason.clone()).or_default()+=g.count;m}),quantity_fill_ratio:(requested > 0.0).then(|| filled / requested),order_equal_adverse_slippage:None,markouts:BTreeMap::new(),orders,
        trading:trading::aggregate(markets,run.currency.as_deref().context("公共经济报告缺少计价资产")?),fee_unavailable_fills:if position.fee.is_none(){position.fill_count as usize}else{0},unconverted_fee_currencies:BTreeSet::new(),timing_semantics:"auxiliary fact identity/revision; net shares and actual cash independently; share fee is inventory, not cash; missing original time stays unavailable".into()})
}
