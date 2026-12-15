//! 公共经济事实的只读账本；修订替换原身份，不合成反向交易。
use crate::live_trading::{Fill, Market, Order, OrderEvent, Run};
use alloy_primitives::U256;
use anyhow::{Context, Result, ensure};
use pm_contracts::{OrderSide, Outcome, Validate, auxiliary::*};
use serde_json::Value;

pub fn wei(value: &str) -> Result<U256> {
    decimal_integer(value, false)?;
    U256::from_str_radix(value, 10).context("经济精确量超出U256")
}
pub fn quantity(value: &str) -> Result<f64> {
    let n = wei(value)?.to_string().parse::<f64>()? / 1e18;
    ensure!(n.is_finite(), "经济展示量不是有限数值");
    Ok(n)
}
/// 旧账户证据使用十六进制 U256；先按整数求差再转换为展示份额。
pub fn quantity_delta(previous: Option<&str>, target: Option<&str>) -> Result<f64> {
    let parse = |value: Option<&str>| -> Result<U256> {
        let value = value.unwrap_or("0");
        if let Some(hex) = value.strip_prefix("0x") {
            U256::from_str_radix(hex, 16).context("外部库存证据数值无效")
        } else {
            wei(value)
        }
    };
    let (previous, target) = (parse(previous)?, parse(target)?);
    Ok(quantity(&previous.abs_diff(target).to_string())?
        * if target >= previous { 1.0 } else { -1.0 })
}
pub fn notional(fact: &FillFact) -> Result<f64> {
    let cash = wei(&fact.cash_wei)?;
    let fee = wei(&fact.fee_wei)?;
    let value = if fact.fee_asset == "collateral" {
        if fact.side == "BUY" {
            cash.checked_sub(fee)
        } else {
            cash.checked_add(fee)
        }
        .context("现金与费用金额不一致")?
    } else {
        cash
    };
    quantity(&value.to_string())
}

fn validate_fill(fact: &FillFact) -> Result<()> {
    fact.validate()?;
    let gross = wei(&fact.gross_quantity_wei)?;
    let net = wei(&fact.net_quantity_wei)?;
    let fee = wei(&fact.fee_wei)?;
    ensure!(net <= gross, "成交净量超过毛量");
    let principal = notional(fact)?;
    if fact.stage != FillStage::Failed {
        ensure!(
            gross > U256::ZERO && principal <= quantity(&fact.gross_quantity_wei)?,
            "成交本金/毛份额无效"
        );
        if fact.fee_asset == "shares" {
            ensure!(
                fact.side == "BUY" && gross.checked_sub(fee) == Some(net),
                "份额费与净份额不一致"
            );
        } else {
            ensure!(net == gross, "现金费不能减少份额");
        }
    }
    Ok(())
}

pub fn bind_account(market: &mut Market, account: &AccountFact) -> Result<()> {
    let Some(definition) = &market.definition else {
        return Ok(());
    };
    ensure!(
        definition.identity.venue == account.venue,
        "账户与市场场所冲突"
    );
    let mut scoped = account.clone();
    scoped.positions_wei.retain(|token, _| {
        definition
            .outcomes
            .iter()
            .any(|o| o.token_id.as_ref() == Some(token))
    });
    scoped
        .accounted_fills
        .retain(|_, f| f.identity == definition.identity);
    if let Some(old) = market.account_events.get(&account.sequence) {
        ensure!(
            old.positions_wei == scoped.positions_wei
                && old.collateral_wei == scoped.collateral_wei,
            "相同账户sequence内容冲突"
        );
    } else {
        market.account_events.insert(account.sequence, scoped);
    }
    Ok(())
}

impl Run {
    pub fn normalize_record(&self, row: &mut Value) -> Result<()> {
        if row["kind"] == "evaluation_market" && !row["definition"].is_null() {
            let d: MarketDefinition = serde_json::from_value(row["definition"].clone())?;
            return crate::ingest::normalize_market_record(row, &d);
        }
        if row["kind"] == "fill_fact" {
            let f: FillFact = serde_json::from_value(row["data"].clone())?;
            f.validate()?;
            row["market_id"] = f.identity.key().into();
            return Ok(());
        }
        let native = crate::ingest::record_market_id(row);
        if let Some(native) = native {
            if let Some(d) = self
                .markets
                .values()
                .filter_map(|m| m.definition.as_ref())
                .find(|d| d.identity.native_market_id == native || d.identity.key() == native)
            {
                crate::ingest::normalize_market_record(row, d)?;
            }
        }
        Ok(())
    }

    pub fn account_event(&mut self, row: &Value) -> Result<()> {
        if !self
            .economic_encoding
            .accepts(row["kind"].as_str().unwrap_or(""))
        {
            return Ok(());
        }
        ensure!(self.execution_available, "观察运行不能接纳真实账户基线");
        let account: AccountFact = serde_json::from_value(row["data"].clone())?;
        ensure!(
            account.schema_version == VERSION && account.observed_at_ns >= 0,
            "账户事实版本/时间错误"
        );
        if let Some(instance) = &self.instance {
            ensure!(
                instance.venue == account.venue && instance.instance_id == account.run.instance_id,
                "账户实例身份冲突"
            );
        }
        for q in account
            .positions_wei
            .values()
            .chain(account.collateral_wei.iter())
        {
            wei(q)?;
        }
        for (key, f) in &account.accounted_fills {
            validate_fill(f)?;
            ensure!(
                key == &f.key() && f.identity.venue == account.venue,
                "基线覆盖身份冲突"
            );
        }
        if let Some(old) = &self.account_snapshot {
            if account.sequence < old.sequence {
                return Ok(());
            }
            if account.sequence == old.sequence {
                let mut comparable = account.clone();
                comparable.run.run_id.clone_from(&old.run.run_id);
                ensure!(old == &comparable, "账户sequence冲突");
                for market in self.markets.values_mut() {
                    bind_account(market, &account)?;
                }
                return Ok(());
            }
        }
        for market in self.markets.values_mut() {
            bind_account(market, &account)?;
        }
        self.account_snapshot = Some(account);
        Ok(())
    }

    pub fn auxiliary_event(&mut self, row: &Value) -> Result<()> {
        let kind = row["kind"].as_str().unwrap_or("");
        if !self.economic_encoding.accepts(kind) {
            return Ok(());
        }
        if kind == "order_state" {
            let fact: OrderFact = serde_json::from_value(row["data"].clone())?;
            let market = row["market_id"].as_str().context("订单市场未关联")?;
            let intent = &row["intent"];
            let ts = row["timestamp_ns"].as_i64().context("订单时间缺失")?;
            let order = self
                .orders
                .entry(fact.client_order_id.clone())
                .or_insert_with(|| Order {
                    id: fact.client_order_id.clone(),
                    market: market.into(),
                    created_ns: ts,
                    instrument: intent["instrument_id"].as_str().unwrap_or("").into(),
                    side: intent["side"].as_str().unwrap_or("").into(),
                    outcome: intent["outcome"].as_str().unwrap_or("").into(),
                    quantity: intent["quantity"].as_f64(),
                    limit_price: intent["limit_price"].as_f64(),
                    ..Default::default()
                });
            ensure!(order.market == market, "订单市场身份冲突");
            if order.events.last().is_none_or(|e| e.timestamp_ns <= ts) {
                order.status = fact.status.to_ascii_lowercase();
                order.terminal = matches!(
                    order.status.as_str(),
                    "filled"
                        | "canceled"
                        | "cancelled"
                        | "rejected"
                        | "denied"
                        | "expired"
                        | "failed"
                );
                if order.status != "denied" {
                    order.submitted_ns.get_or_insert(ts);
                }
            }
            let signature = serde_json::to_string(row)?;
            if order.seen_events.insert(signature) {
                order.events.push(OrderEvent {
                    stage: fact.status,
                    timestamp_ns: ts,
                    venue_timestamp_ns: None,
                    quantity: fact
                        .cumulative_net_quantity_wei
                        .as_deref()
                        .map(quantity)
                        .transpose()?,
                    price: None,
                    reason: None,
                });
            }
            return Ok(());
        }
        let fact: FillFact = serde_json::from_value(row["data"].clone())?;
        validate_fill(&fact)?;
        let key = fact.key();
        if let Some(instance) = &self.instance {
            ensure!(
                instance.instance_id == fact.run.instance_id
                    && instance.venue == fact.identity.venue,
                "成交实例冲突"
            );
        }
        let m = self
            .markets
            .get(&fact.identity.key())
            .context("成交缺少已验证市场定义")?;
        ensure!(
            m.definition
                .as_ref()
                .is_some_and(|d| d.identity == fact.identity),
            "成交市场身份冲突"
        );
        if let Some(old) = self.fills.get(&key).and_then(|f| f.economic.as_ref()) {
            if old.revision > fact.revision {
                return Ok(());
            }
            if old.revision == fact.revision {
                let mut same_run = fact.clone();
                same_run.run.run_id.clone_from(&old.run.run_id);
                ensure!(old == &same_run, "相同成交修订内容冲突");
                return Ok(());
            }
            ensure!(
                old.stage != FillStage::Confirmed || fact.stage != FillStage::Provisional,
                "已确认成交不能退回暂记"
            );
            ensure!(
                old.economic_at_ns == fact.economic_at_ns
                    && old.outcome == fact.outcome
                    && old.side == fact.side
                    && old.client_order_id == fact.client_order_id,
                "成交修订改变经济身份"
            );
        }
        let net = quantity(&fact.net_quantity_wei)?;
        let gross = quantity(&fact.gross_quantity_wei)?;
        ensure!(
            wei(&fact.net_quantity_wei)? <= wei(&fact.gross_quantity_wei)?
                && (gross > 0.0 || fact.stage == FillStage::Failed),
            "成交毛净量错误"
        );
        let price = if gross > 0.0 {
            notional(&fact)? / gross
        } else {
            0.0
        };
        ensure!((0.0..=1.0).contains(&price), "成交本金/毛份额价格无效");
        self.fill_sequence += u64::from(!self.fills.contains_key(&key));
        let sequence = self
            .fills
            .get(&key)
            .map_or(self.fill_sequence, |f| f.sequence);
        let failed = fact.stage == FillStage::Failed;
        self.fills.insert(
            key.clone(),
            Fill {
                original: pm_evaluation::trading::Fill {
                    id: key,
                    order_id: fact.client_order_id.clone(),
                    slug: fact.identity.key(),
                    timestamp_ns: fact.economic_at_ns.unwrap_or(0),
                    outcome: if fact.outcome == "YES" {
                        Outcome::Yes
                    } else {
                        Outcome::No
                    },
                    side: if fact.side == "BUY" {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    },
                    quantity: if failed { 0.0 } else { net },
                    price,
                    fee: Some(if failed || fact.fee_asset == "shares" {
                        0.0
                    } else {
                        quantity(&fact.fee_wei)?
                    }),
                    fee_currency: "USDT".into(),
                },
                economic: Some(fact),
                sequence,
                voided_quantity: 0.0,
                voided_fee: Some(0.0),
            },
        );
        self.currency = Some("USDT".into());
        Ok(())
    }
}
