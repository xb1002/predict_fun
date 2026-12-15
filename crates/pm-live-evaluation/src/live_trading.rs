//! 实盘交易事实账本。普通决策只更新估值，订单与成交采用全量审计事实。
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Ledger {
    pub runs: BTreeMap<String, Run>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Run {
    pub id: String,
    pub strategy: String,
    #[serde(default)]
    pub signal_recording: String,
    pub started_ns: i64,
    pub submission_enabled: bool,
    #[serde(default)]
    pub execution_available: bool,
    #[serde(default)]
    pub instance: Option<pm_contracts::auxiliary::InstanceDescription>,
    #[serde(default)]
    pub economic_encoding: pm_contracts::auxiliary::Encoding,
    #[serde(default)]
    pub account_snapshot: Option<pm_contracts::auxiliary::AccountFact>,
    pub currency: Option<String>,
    pub markets: BTreeMap<String, Market>,
    pub orders: BTreeMap<String, Order>,
    #[serde(default)]
    pub fills: BTreeMap<String, Fill>,
    pub signals: BTreeMap<String, Signal>,
    pub gates: BTreeMap<String, Gate>,
    #[serde(default)]
    pub fill_sequence: u64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Market {
    #[serde(default)]
    pub definition: Option<pm_contracts::auxiliary::MarketDefinition>,
    #[serde(default)]
    pub account_events: BTreeMap<u64, pm_contracts::auxiliary::AccountFact>,
    pub slug: String,
    pub yes_instrument: String,
    pub no_instrument: String,
    pub expiry_ns: i64,
    pub risk: Value,
    pub quote: Option<Quote>,
    pub initial: Option<InitialPosition>,
    pub settlement: Option<(i64, f64)>,
    #[serde(default)]
    pub settlement_revision: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Quote {
    pub timestamp_ns: i64,
    pub yes_bid: f64,
    pub yes_ask: f64,
    pub no_bid: f64,
    pub no_ask: f64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct InitialPosition {
    pub timestamp_ns: i64,
    pub yes_quantity: f64,
    pub no_quantity: f64,
    pub yes_cost: Option<f64>,
    pub no_cost: Option<f64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Signal {
    pub timestamp_ns: i64,
    pub market: String,
    pub enabled: bool,
    pub intents: Vec<Value>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Gate {
    pub timestamp_ns: i64,
    pub market: String,
    pub reason: String,
    pub count: u64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Order {
    pub id: String,
    pub market: String,
    pub decision_id: Option<String>,
    pub instrument: String,
    pub side: String,
    pub outcome: String,
    pub quantity: Option<f64>,
    pub limit_price: Option<f64>,
    pub created_ns: i64,
    pub submitted_ns: Option<i64>,
    pub status: String,
    pub terminal: bool,
    pub events: Vec<OrderEvent>,
    pub latency: BTreeMap<String, u64>,
    pub seen_events: BTreeSet<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OrderEvent {
    pub stage: String,
    pub timestamp_ns: i64,
    pub venue_timestamp_ns: Option<i64>,
    pub quantity: Option<f64>,
    pub price: Option<f64>,
    pub reason: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Fill {
    #[serde(default)]
    pub economic: Option<pm_contracts::auxiliary::FillFact>,
    pub original: pm_evaluation::trading::Fill,
    #[serde(default)]
    pub sequence: u64,
    pub voided_quantity: f64,
    pub voided_fee: Option<f64>,
}
impl Fill {
    /// 订单履约使用毛量和本金，库存仍使用 original 中的净量。
    pub fn execution_amounts(&self) -> Result<(f64, f64)> {
        if let Some(fact) = &self.economic {
            if fact.stage == pm_contracts::auxiliary::FillStage::Failed {
                return Ok((0.0, 0.0));
            }
            Ok((
                crate::auxiliary_trading::quantity(&fact.gross_quantity_wei)?,
                crate::auxiliary_trading::notional(fact)?,
            ))
        } else {
            let quantity = self.original.quantity - self.voided_quantity;
            Ok((quantity, quantity * self.original.price))
        }
    }
}

fn text<'a>(v: &'a Value, name: &str) -> Result<&'a str> {
    v[name]
        .as_str()
        .with_context(|| format!("交易字段 {name} 缺失"))
}
fn number(v: &Value) -> Result<f64> {
    let n = match v {
        Value::String(s) => s.parse()?,
        _ => v.as_f64().context("交易数值缺失")?,
    };
    ensure!(n.is_finite(), "交易数值非有限值");
    Ok(n)
}
fn optional_number(v: &Value) -> Result<Option<f64>> {
    if v.is_null() {
        Ok(None)
    } else {
        number(v).map(Some)
    }
}
fn timestamp(v: &Value) -> Result<i64> {
    v["ts_init"]
        .as_i64()
        .or_else(|| v["timestamp_ns"].as_i64())
        .context("交易时间戳缺失")
}
impl Ledger {
    pub fn ingest(&mut self, row: &Value) -> Result<()> {
        let kind = row["kind"].as_str().unwrap_or("");
        if !matches!(
            kind,
            "run_metadata"
                | "evaluation_market"
                | "decision"
                | "order_signal"
                | "signal_gate"
                | "order_dispatch"
                | "cancel_requested"
                | "risk_state"
                | "trading_initial_position"
                | "evaluation_event"
                | "trading_settlement"
                | "evaluation_settlement"
                | "control_applied"
                | "order_state"
                | "fill_fact"
                | "account_baseline"
                | "inventory_adjustment"
        ) {
            return Ok(());
        }
        let run_id = text(row, "run_id")?;
        if kind == "run_metadata" {
            let instance = row
                .get("instance")
                .filter(|v| !v.is_null())
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;
            let economic_encoding = row
                .get("economic_encoding")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default();
            self.runs.entry(run_id.into()).or_insert_with(|| Run {
                id: run_id.into(),
                strategy: row["strategy_name"].as_str().unwrap_or("未知策略").into(),
                signal_recording: row["signal_recording"].as_str().unwrap_or("").into(),
                started_ns: row["timestamp_ns"].as_i64().unwrap_or(0),
                submission_enabled: row["submission_enabled"] == true,
                execution_available: row["execution_available"] == true
                    || row["submission_enabled"] == true,
                instance,
                currency: Some("USDT".into()),
                economic_encoding,
                ..Default::default()
            });
            return Ok(());
        }
        let run = self
            .runs
            .get_mut(run_id)
            .context("交易记录先于 run_metadata")?;
        let mut normalized = row.clone();
        run.normalize_record(&mut normalized)?;
        let row = &normalized;
        if matches!(kind, "account_baseline" | "inventory_adjustment") {
            return run.account_event(row);
        }
        if kind == "control_applied" {
            run.execution_available |= run.submission_enabled || row["submission_enabled"] == true;
            run.submission_enabled = row["submission_enabled"] == true;
            return Ok(());
        }
        if kind == "evaluation_market" {
            run.define_market(&row["context"])?;
            return Ok(());
        }
        if kind == "decision" || kind == "order_signal" {
            let context = &row["context"];
            let market = &context["market"];
            run.define_market(market)?;
            let slug = text(market, "market_id")?;
            let m = run.markets.get_mut(slug).unwrap();
            let ts = market["book_timestamp_ns"]
                .as_i64()
                .filter(|t| *t > 0)
                .unwrap_or(market["timestamp_ns"].as_i64().context("报价时间缺失")?);
            if m.quote.as_ref().is_none_or(|q| q.timestamp_ns <= ts) {
                let values = [
                    number(&market["yes_bid"])?,
                    number(&market["yes_ask"])?,
                    number(&market["no_bid"])?,
                    number(&market["no_ask"])?,
                ];
                ensure!(
                    values.iter().all(|p| (0.0..=1.0).contains(p))
                        && values[0] <= values[1]
                        && values[2] <= values[3],
                    "估值盘口无效"
                );
                m.quote = Some(Quote {
                    timestamp_ns: ts,
                    yes_bid: values[0],
                    yes_ask: values[1],
                    no_bid: values[2],
                    no_ask: values[3],
                });
            }
            // 旧日志只在初次观察尚无成交时建立零库存基线；非零库存没有成本不能推算。
            if m.initial.is_none() && !run.fills.values().any(|f| f.original.slug == slug) {
                let yes = number(&context["execution"]["yes_position_qty"])?;
                let no = number(&context["execution"]["no_position_qty"])?;
                m.initial = Some(InitialPosition {
                    timestamp_ns: market["timestamp_ns"].as_i64().unwrap_or(ts),
                    yes_quantity: yes,
                    no_quantity: no,
                    yes_cost: (yes == 0.0).then_some(0.0),
                    no_cost: (no == 0.0).then_some(0.0),
                });
            }
            if kind == "order_signal" {
                let id = text(row, "decision_id")?;
                let intents = row["intents"].as_array().context("信号意图缺失")?.clone();
                run.signals.entry(id.into()).or_insert(Signal {
                    timestamp_ns: row["evaluation_started_ns"]
                        .as_i64()
                        .context("信号时间缺失")?,
                    market: slug.into(),
                    enabled: row["submission_enabled"] == true,
                    intents,
                });
            }
            return Ok(());
        }
        if kind == "signal_gate" {
            let key = pm_evaluation::storage::fingerprint(row)?;
            run.gates.entry(key).or_insert(Gate {
                timestamp_ns: timestamp(row)?,
                market: text(row, "market_id")?.into(),
                reason: text(row, "reason")?.into(),
                count: row["intent_count"].as_u64().unwrap_or(1),
            });
            return Ok(());
        }
        if kind == "risk_state" {
            run.markets
                .get_mut(text(row, "market_id")?)
                .context("风险市场缺失")?
                .risk = row["risk"]["execution"].clone();
            return Ok(());
        }
        if kind == "trading_initial_position" {
            if !row["context"].is_null() {
                run.define_market(&row["context"])?;
            }
            let m = run
                .markets
                .get_mut(text(row, "market_id")?)
                .context("初始库存市场缺失")?;
            let initial: InitialPosition = serde_json::from_value(row["position"].clone())?;
            ensure!(
                [initial.yes_quantity, initial.no_quantity]
                    .iter()
                    .all(|v| v.is_finite() && *v >= 0.0)
                    && [initial.yes_cost, initial.no_cost]
                        .into_iter()
                        .flatten()
                        .all(|v| v.is_finite() && v >= 0.0),
                "初始库存数量或成本无效"
            );
            m.initial = Some(initial);
            return Ok(());
        }
        if matches!(
            kind,
            "evaluation_event" | "trading_settlement" | "evaluation_settlement"
        ) {
            let revision = if kind == "evaluation_settlement" {
                Some(
                    row["settlement"]["revision"]
                        .as_u64()
                        .context("结算修订号缺失")?,
                )
            } else {
                None
            };
            let settlement = if kind == "trading_settlement" {
                Some((timestamp(row)?, number(&row["yes_value"])?))
            } else if kind == "evaluation_settlement" {
                if row["settlement"]["finalised"] == true {
                    Some((
                        row["settlement"]["confirmed_at_ns"]
                            .as_i64()
                            .context("结算确认时间缺失")?,
                        number(&row["settlement"]["yes_value"])?,
                    ))
                } else {
                    None
                }
            } else if row["event"]["envelope"]["kind"] == "market_resolved" {
                ensure!(
                    matches!(row["event"]["winning_outcome"].as_str(), Some("YES" | "NO")),
                    "结算方向无效"
                );
                Some((
                    row["event"]["envelope"]["ts_init_ns"]
                        .as_i64()
                        .context("结算时间缺失")?,
                    if row["event"]["winning_outcome"] == "YES" {
                        1.0
                    } else {
                        0.0
                    },
                ))
            } else {
                None
            };
            if let Some((ts, value)) = settlement {
                ensure!((0.0..=1.0).contains(&value), "结算价无效");
                let m = run
                    .markets
                    .get_mut(text(row, "market_id")?)
                    .context("结算市场缺失")?;
                if let Some((_, old)) = m.settlement {
                    let previous_revision = m.settlement_revision.unwrap_or(0);
                    if revision.is_some_and(|r| r < previous_revision) {
                        return Ok(());
                    }
                    ensure!(
                        old == value || revision.is_some_and(|r| r > previous_revision),
                        "结算修订需显式处理"
                    );
                    if old != value {
                        m.settlement = Some((ts, value));
                    }
                } else {
                    m.settlement = Some((ts, value));
                }
                if let Some(revision) = revision {
                    m.settlement_revision = Some(revision);
                }
            }
            return Ok(());
        }
        if !run.submission_enabled && !run.execution_available {
            return Ok(());
        }
        if matches!(kind, "order_state" | "fill_fact") {
            return run.auxiliary_event(row);
        }
        run.order_event(row, kind)
    }
}
impl Run {
    fn define_market(&mut self, context: &Value) -> Result<()> {
        let slug = text(context, "market_id")?;
        let yes = text(context, "yes_instrument_id")?;
        let no = text(context, "no_instrument_id")?;
        let m = self.markets.entry(slug.into()).or_insert_with(|| Market {
            slug: slug.into(),
            yes_instrument: yes.into(),
            no_instrument: no.into(),
            expiry_ns: context["expiry_ns"].as_i64().unwrap_or(0),
            ..Default::default()
        });
        ensure!(
            m.yes_instrument == yes && m.no_instrument == no,
            "市场合约发生变化"
        );
        if let Some(value) = context.get("definition") {
            let definition: pm_contracts::auxiliary::MarketDefinition =
                serde_json::from_value(value.clone())?;
            pm_contracts::Validate::validate(&definition)?;
            ensure!(
                m.definition.as_ref().is_none_or(|old| old == &definition),
                "交易市场定义冲突"
            );
            m.definition = Some(definition);
        }
        if let Some(account) = &self.account_snapshot {
            crate::auxiliary_trading::bind_account(m, account)?;
        }
        Ok(())
    }
    fn order_event(&mut self, row: &Value, kind: &str) -> Result<()> {
        let event = row;
        let stage = match kind {
            "cancel_requested" => "cancel_requested",
            "order_dispatch" => "dispatch",
            _ => return Ok(()),
        }
        .to_owned();
        let id = text(event, "client_order_id")?.to_owned();
        let ts = timestamp(event)?;
        let instrument = event["instrument_id"]
            .as_str()
            .or_else(|| row["intent"]["instrument_id"].as_str())
            .unwrap_or("");
        let market = crate::ingest::record_market_id(row)
            .or_else(|| self.orders.get(&id).map(|o| o.market.as_str()))
            .or_else(|| {
                self.markets
                    .values()
                    .find(|m| m.yes_instrument == instrument || m.no_instrument == instrument)
                    .map(|m| m.slug.as_str())
            })
            .context("订单市场无法确定")?
            .to_owned();
        let m = self.markets.get(&market).context("订单市场缺失")?;
        let order = self.orders.entry(id.clone()).or_insert_with(|| Order {
            id: id.clone(),
            market,
            created_ns: ts,
            instrument: instrument.into(),
            ..Default::default()
        });
        let signature = event["event_id"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or(pm_evaluation::storage::fingerprint(event)?);
        if !order.seen_events.insert(signature) {
            return Ok(());
        }
        if kind == "order_dispatch" && self.signal_recording == "order_dispatch" {
            self.signals.entry(id.clone()).or_insert(Signal {
                timestamp_ns: row["input_received_ns"].as_i64().unwrap_or(ts),
                market: order.market.clone(),
                enabled: row["submission_enabled"] == true,
                intents: vec![row["intent"].clone()],
            });
        }
        let update_status = !order.events.iter().any(|e| e.timestamp_ns > ts) && !order.terminal;
        order.created_ns = order.created_ns.min(ts);
        if !instrument.is_empty() {
            order.instrument = instrument.into();
        }
        order.outcome = if order.instrument == m.yes_instrument {
            "YES"
        } else if order.instrument == m.no_instrument {
            "NO"
        } else {
            ""
        }
        .into();
        if let Some(side) = event["order_side"]
            .as_str()
            .or_else(|| row["intent"]["side"].as_str())
        {
            order.side = side.into();
        }
        if let Some(q) = optional_number(&event["quantity"])?
            .or(optional_number(&row["quality"]["quantity"])?)
            .or(optional_number(&row["intent"]["quantity"])?)
        {
            order.quantity = Some(q);
        }
        if let Some(p) = optional_number(&row["intent"]["limit_price"])? {
            order.limit_price = Some(p);
        }
        if let Some(d) = row["decision_id"]
            .as_str()
            .or_else(|| row["latency"]["decision_id"].as_str())
        {
            order.decision_id = Some(d.into());
        }
        if let Some(l) = row["latency"].as_object() {
            for (name, v) in l {
                if let Some(ns) = v.as_u64() {
                    order.latency.insert(name.clone(), ns);
                }
            }
        }
        let dispatched = stage == "dispatch"
            && (row["dispatched"] == true || row["latency"]["dispatch_ns"].is_number());
        if dispatched {
            order.submitted_ns.get_or_insert(ts);
        }
        let stage = if stage == "dispatch" && !dispatched {
            "blocked_before_dispatch".into()
        } else {
            stage
        };
        if update_status && stage == "blocked_before_dispatch" {
            order.status = stage.clone();
        }
        if let Some(status) = row["quality"]["status"].as_str().filter(|_| update_status) {
            order.status = status.to_ascii_lowercase();
        }
        order.terminal = matches!(
            order.status.as_str(),
            "filled"
                | "canceled"
                | "cancelled"
                | "rejected"
                | "denied"
                | "expired"
                | "blocked_before_dispatch"
        );
        order.events.push(OrderEvent {
            stage: stage.clone(),
            timestamp_ns: ts,
            venue_timestamp_ns: event["ts_event"].as_i64(),
            quantity: optional_number(&event["last_qty"])?,
            price: optional_number(&event["last_px"])?,
            reason: event["reason"]
                .as_str()
                .or_else(|| row["gate_reason"].as_str())
                .map(str::to_owned),
        });
        Ok(())
    }
}
