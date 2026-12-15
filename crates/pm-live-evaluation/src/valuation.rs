//! 平均成本账本和市场估值；费用、初始成本和有效报价缺失时不伪造收益。
use crate::live_trading::{Market, Run};
use pm_contracts::{OrderSide, Outcome};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Position {
    #[serde(default)]
    pub yes_quantity_wei: Option<String>,
    #[serde(default)]
    pub no_quantity_wei: Option<String>,
    #[serde(default)]
    pub share_fee: Option<f64>,
    #[serde(default)]
    /// 兼容旧字段名；表示仍采用估算费用的成交数，不代表等待链上确认。
    pub provisional_fills: u64,
    pub slug: String,
    pub status: String,
    pub yes_quantity: f64,
    pub no_quantity: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmed_yes_quantity: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmed_no_quantity: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sellable_yes_quantity: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sellable_no_quantity: Option<f64>,
    pub yes_average_cost: Option<f64>,
    pub no_average_cost: Option<f64>,
    pub cost: Option<f64>,
    pub pending_yes: f64,
    pub pending_no: f64,
    pub pending_reduce_yes: f64,
    pub pending_reduce_no: f64,
    pub fill_count: u64,
    pub bought_quantity: f64,
    pub sold_quantity: f64,
    pub buy_average_price: Option<f64>,
    pub sell_average_price: Option<f64>,
    pub fee: Option<f64>,
    pub realised_gross: Option<f64>,
    pub realised_net: Option<f64>,
    pub unrealised: Option<f64>,
    pub total_net: Option<f64>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Pnl {
    pub timestamp_ns: i64,
    pub realised_gross: Option<f64>,
    pub realised_net: Option<f64>,
    pub unrealised: Option<f64>,
    pub total_net: Option<f64>,
    pub fee: Option<f64>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CurvePoint {
    #[serde(flatten)]
    pub pnl: Pnl,
    pub drawdown: Option<f64>,
    pub max_drawdown: Option<f64>,
    pub high_water: f64,
}
#[derive(Default)]
struct Inventory {
    quantity: f64,
    cost: Option<f64>,
}
impl Inventory {
    fn apply(&mut self, side: OrderSide, q: f64, p: f64) -> Option<f64> {
        if side == OrderSide::Buy {
            self.quantity += q;
            self.cost = self.cost.map(|c| c + q * p);
            Some(0.0)
        } else {
            if q > self.quantity + 1e-9 {
                self.quantity -= q;
                self.cost = None;
                return None;
            }
            let realised = self
                .cost
                .filter(|_| self.quantity > 0.0)
                .map(|cost| q * (p - cost / self.quantity));
            self.cost = self.cost.map(|cost| {
                if self.quantity > 0.0 {
                    cost * (1.0 - q / self.quantity).max(0.0)
                } else {
                    0.0
                }
            });
            self.quantity = (self.quantity - q).max(0.0);
            realised
        }
    }
    fn average(&self) -> Option<f64> {
        self.cost
            .filter(|_| self.quantity > 0.0)
            .map(|cost| cost / self.quantity)
    }
}
fn value(m: &Market, yes: &Inventory, no: &Inventory, now: i64, max_age: i64) -> Option<f64> {
    if yes.quantity == 0.0 && no.quantity == 0.0 {
        return Some(0.0);
    }
    let q = m.quote.as_ref().filter(|q| {
        now >= q.timestamp_ns && now - q.timestamp_ns <= max_age && now < m.expiry_ns
    })?;
    Some(yes.quantity * (q.yes_bid + q.yes_ask) / 2.0 + no.quantity * (q.no_bid + q.no_ask) / 2.0)
}
pub fn positions(run: &Run, now: i64, max_quote_age_ns: i64) -> Vec<Position> {
    let mut by_market: BTreeMap<&str, Vec<_>> = BTreeMap::new();
    for f in run
        .fills
        .values()
        .filter(|f| f.original.timestamp_ns <= now && f.original.quantity > f.voided_quantity)
    {
        by_market.entry(&f.original.slug).or_default().push(f);
    }
    run.markets
        .values()
        .map(|m| {
            if run.economic_encoding == pm_contracts::auxiliary::Encoding::AuxiliaryV1 {
                return auxiliary_position(run, m, now, max_quote_age_ns);
            }
            let initial = m.initial.as_ref();
            let mut yes = Inventory {
                quantity: initial.map_or(0.0, |i| i.yes_quantity),
                cost: initial.and_then(|i| i.yes_cost),
            };
            let mut no = Inventory {
                quantity: initial.map_or(0.0, |i| i.no_quantity),
                cost: initial.and_then(|i| i.no_cost),
            };
            let mut realised = initial.map(|_| 0.0);
            let mut fee = Some(0.0);
            let mut fills = by_market.remove(m.slug.as_str()).unwrap_or_default();
            // 初始库存已经包含基线时点之前的成交，回读它们不能再增加库存或费用。
            if let Some(initial) = initial {
                fills.retain(|f| f.original.timestamp_ns >= initial.timestamp_ns);
            }
            fills.sort_by(|a, b| {
                (a.original.timestamp_ns, a.sequence, &a.original.id).cmp(&(
                    b.original.timestamp_ns,
                    b.sequence,
                    &b.original.id,
                ))
            });
            let mut bought = 0.0;
            let mut sold = 0.0;
            let mut buy_cash = 0.0;
            let mut sell_cash = 0.0;
            for f in &fills {
                let t = &f.original;
                let q = t.quantity - f.voided_quantity;
                let result = if t.outcome == Outcome::Yes {
                    yes.apply(t.side, q, t.price)
                } else {
                    no.apply(t.side, q, t.price)
                };
                realised = realised.zip(result).map(|(a, b)| a + b);
                fee = fee
                    .zip(t.fee.zip(f.voided_fee).map(|(a, b)| a - b))
                    .map(|(a, b)| a + b);
                if t.side == OrderSide::Buy {
                    bought += q;
                    buy_cash += q * t.price;
                } else {
                    sold += q;
                    sell_cash += q * t.price;
                }
            }
            let cost = yes.cost.zip(no.cost).map(|(a, b)| a + b);
            let net = realised.zip(fee).map(|(r, f)| r - f);
            let risk = &m.risk;
            let base = Position {
                yes_quantity_wei: None,
                no_quantity_wei: None,
                share_fee: None,
                provisional_fills: 0,
                slug: m.slug.clone(),
                status: String::new(),
                yes_quantity: yes.quantity,
                no_quantity: no.quantity,
                confirmed_yes_quantity: Some(yes.quantity),
                confirmed_no_quantity: Some(no.quantity),
                sellable_yes_quantity: Some(
                    (yes.quantity - risk["pending_reduce_yes_qty"].as_f64().unwrap_or(0.0))
                        .max(0.0),
                ),
                sellable_no_quantity: Some(
                    (no.quantity - risk["pending_reduce_no_qty"].as_f64().unwrap_or(0.0)).max(0.0),
                ),
                yes_average_cost: yes.average(),
                no_average_cost: no.average(),
                cost,
                pending_yes: risk["pending_yes_qty"].as_f64().unwrap_or(0.0),
                pending_no: risk["pending_no_qty"].as_f64().unwrap_or(0.0),
                pending_reduce_yes: risk["pending_reduce_yes_qty"].as_f64().unwrap_or(0.0),
                pending_reduce_no: risk["pending_reduce_no_qty"].as_f64().unwrap_or(0.0),
                fill_count: fills.len() as u64,
                bought_quantity: bought,
                sold_quantity: sold,
                buy_average_price: (bought > 0.0).then(|| buy_cash / bought),
                sell_average_price: (sold > 0.0).then(|| sell_cash / sold),
                fee,
                realised_gross: realised,
                realised_net: net,
                unrealised: None,
                total_net: None,
            };
            mark_position(&base, m, now, max_quote_age_ns)
        })
        .collect()
}

fn auxiliary_position(run: &Run, m: &Market, now: i64, max_age: i64) -> Position {
    use crate::auxiliary_trading::{notional, quantity, wei};
    use alloy_primitives::U256;
    use pm_contracts::auxiliary::FillStage;
    let mut result = Position {
        slug: m.slug.clone(),
        ..Default::default()
    };
    let Some(definition) = &m.definition else {
        result.status = "market_definition_unavailable".into();
        return result;
    };
    let Some(account) = m
        .account_events
        .values()
        .filter(|a| a.observed_at_ns <= now)
        .max_by_key(|a| (a.observed_at_ns, a.sequence))
    else {
        result.status = "account_baseline_unavailable".into();
        return result;
    };
    let initial = |index: usize| -> Option<U256> {
        let token = definition.outcomes[index].token_id.as_ref()?;
        wei(account.positions_wei.get(token).map_or("0", String::as_str)).ok()
    };
    let (Some(mut y), Some(mut n)) = (initial(0), initial(1)) else {
        result.status = "account_token_identity_unavailable".into();
        return result;
    };
    let mut yes = Inventory {
        quantity: quantity(&y.to_string()).unwrap(),
        cost: (y == U256::ZERO).then_some(0.0),
    };
    let mut no = Inventory {
        quantity: quantity(&n.to_string()).unwrap(),
        cost: (n == U256::ZERO).then_some(0.0),
    };
    let mut realised = Some(0.0);
    let mut fees = Some(0.0);
    let mut share_fee = 0.0;
    let mut count = 0;
    let mut bought = 0.0;
    let mut sold = 0.0;
    let mut buy_cash = 0.0;
    let mut sell_cash = 0.0;
    let mut fills = run
        .fills
        .values()
        .filter(|f| f.original.slug == m.slug)
        .collect::<Vec<_>>();
    fills.sort_by_key(|f| (f.original.timestamp_ns, f.sequence));
    for f in fills {
        let Some(fact) = &f.economic else { continue };
        if fact.economic_at_ns.is_some_and(|t| t > now) {
            continue;
        }
        let failed = fact.stage == FillStage::Failed;
        if !failed {
            count += 1;
            let q = quantity(&fact.net_quantity_wei).unwrap();
            let cash = notional(fact).unwrap();
            if fact.side == "BUY" {
                bought += q;
                buy_cash += cash;
            } else {
                sold += q;
                sell_cash += cash;
            }
            if fact.fee_asset == "shares" {
                share_fee += quantity(&fact.fee_wei).unwrap();
            } else {
                fees = fees.map(|v| v + quantity(&fact.fee_wei).unwrap());
            }
            if fact.fee_estimated {
                result.provisional_fills += 1;
            }
            if fact.economic_at_ns.is_none() {
                realised = None;
                fees = None;
            }
        }
        let old = account.accounted_fills.get(&fact.key());
        if old.is_some_and(|o| o.revision >= fact.revision) {
            continue;
        }
        if old.is_none()
            && account.coverage.iter().any(|s| {
                s == &fact.key() || s == &format!("{}:{}", fact.order_hash, fact.settlement_id)
            })
        {
            continue;
        }
        if old.is_none()
            && fact
                .economic_at_ns
                .is_some_and(|t| t < account.observed_at_ns)
        {
            realised = None;
            fees = None;
            continue;
        }
        let q = if failed {
            U256::ZERO
        } else {
            wei(&fact.net_quantity_wei).unwrap()
        };
        let previous = old
            .filter(|o| o.stage != FillStage::Failed)
            .map(|o| wei(&o.net_quantity_wei).unwrap())
            .unwrap_or_default();
        let inventory = if fact.outcome == "YES" {
            &mut yes
        } else {
            &mut no
        };
        let exact = if fact.outcome == "YES" {
            &mut y
        } else {
            &mut n
        };
        let (add, amount) = if q >= previous {
            (true, q - previous)
        } else {
            (false, previous - q)
        };
        let add = if fact.side == "BUY" { add } else { !add };
        let updated = if add {
            exact.checked_add(amount)
        } else {
            exact.checked_sub(amount)
        };
        let Some(updated) = updated else {
            result.status = "account_inventory_conflict".into();
            return result;
        };
        *exact = updated;
        let cash = if failed { 0.0 } else { notional(fact).unwrap() };
        let old_cash = old
            .filter(|o| o.stage != FillStage::Failed)
            .map(|o| notional(o).unwrap())
            .unwrap_or(0.0);
        let cash_delta = cash - old_cash;
        if old.is_some() {
            if fact.side == "BUY" {
                inventory.cost = inventory.cost.map(|c| c + cash_delta);
            } else {
                realised = realised.map(|r| r + cash_delta);
                if q != previous {
                    inventory.cost = None;
                }
            }
            inventory.quantity = quantity(&updated.to_string()).unwrap();
        } else if !failed {
            let q = quantity(&q.to_string()).unwrap();
            let r = if q > 0.0 {
                inventory.apply(f.original.side, q, cash / q)
            } else {
                None
            };
            realised = realised.zip(r).map(|(a, b)| a + b);
            inventory.quantity = quantity(&updated.to_string()).unwrap();
        }
    }
    result.yes_quantity = yes.quantity;
    result.no_quantity = no.quantity;
    result.pending_yes = m.risk["pending_yes_qty"].as_f64().unwrap_or(0.0);
    result.pending_no = m.risk["pending_no_qty"].as_f64().unwrap_or(0.0);
    result.pending_reduce_yes = m.risk["pending_reduce_yes_qty"].as_f64().unwrap_or(0.0);
    result.pending_reduce_no = m.risk["pending_reduce_no_qty"].as_f64().unwrap_or(0.0);
    // 交易所成交已生效；旧链上阶段只作为证据保存，不冻结统计库存。
    result.confirmed_yes_quantity = Some(yes.quantity);
    result.confirmed_no_quantity = Some(no.quantity);
    result.sellable_yes_quantity = result
        .confirmed_yes_quantity
        .map(|q| (q - result.pending_reduce_yes).max(0.0));
    result.sellable_no_quantity = result
        .confirmed_no_quantity
        .map(|q| (q - result.pending_reduce_no).max(0.0));
    result.yes_quantity_wei = Some(y.to_string());
    result.no_quantity_wei = Some(n.to_string());
    result.yes_average_cost = yes.average();
    result.no_average_cost = no.average();
    result.cost = yes.cost.zip(no.cost).map(|(a, b)| a + b);
    result.realised_gross = realised;
    result.fee = fees;
    result.share_fee = Some(share_fee);
    result.fill_count = count;
    result.bought_quantity = bought;
    result.sold_quantity = sold;
    result.buy_average_price = (bought > 0.0).then(|| buy_cash / bought);
    result.sell_average_price = (sold > 0.0).then(|| sell_cash / sold);
    mark_position(&result, m, now, max_age)
}
/// 基线只含成交和费用，不含结算收益；刷新报价时间或结算不必重放成交历史。
pub fn mark_position(base: &Position, market: &Market, now: i64, max_age: i64) -> Position {
    let mut result = base.clone();
    // 提前发现的市场只有合约元数据，不属于已建立的账户估值范围。
    // 有库存/成交、报价、风险或初始基线的市场仍须保留真实的未知成本。
    if market.initial.is_none()
        && market.quote.is_none()
        && market.risk.is_null()
        && base.fill_count == 0
        && base.yes_quantity == 0.0
        && base.no_quantity == 0.0
        && base.bought_quantity == 0.0
        && base.sold_quantity == 0.0
        && base.fee == Some(0.0)
    {
        result.status = "uninitialized".into();
        return result;
    }
    let settled = market.settlement.filter(|(ts, _)| *ts <= now);
    result.status = if settled.is_some() {
        "settled"
    } else if now >= market.expiry_ns {
        "awaiting_settlement"
    } else {
        "active"
    }
    .into();
    result.realised_gross = if let Some((_, p)) = settled {
        base.realised_gross
            .zip(base.cost)
            .map(|(r, c)| r + base.yes_quantity * p + base.no_quantity * (1.0 - p) - c)
    } else {
        base.realised_gross
    };
    result.realised_net = result.realised_gross.zip(base.fee).map(|(r, f)| r - f);
    result.unrealised = if settled.is_some() {
        Some(0.0)
    } else {
        value(
            market,
            &Inventory {
                quantity: base.yes_quantity,
                cost: None,
            },
            &Inventory {
                quantity: base.no_quantity,
                cost: None,
            },
            now,
            max_age,
        )
        .zip(base.cost)
        .map(|(v, c)| v - c)
    };
    result.total_net = result
        .realised_net
        .zip(result.unrealised)
        .map(|(r, u)| r + u);
    result
}
pub fn pnl(positions: &[Position], timestamp_ns: i64) -> Pnl {
    let sum = |field: fn(&Position) -> Option<f64>| {
        positions
            .iter()
            .filter(|p| p.status != "uninitialized")
            .try_fold(0.0, |a, p| field(p).map(|b| a + b))
    };
    Pnl {
        timestamp_ns,
        realised_gross: sum(|p| p.realised_gross),
        realised_net: sum(|p| p.realised_net),
        unrealised: sum(|p| p.unrealised),
        total_net: sum(|p| p.total_net),
        fee: sum(|p| p.fee),
    }
}
pub fn append_curve(points: &mut Vec<CurvePoint>, pnl: Pnl) {
    if points
        .last()
        .is_some_and(|p| p.pnl.timestamp_ns > pnl.timestamp_ns)
    {
        return;
    }
    let old = points.last();
    let peak = old.map_or(0.0, |p| p.high_water);
    let drawdown = pnl.total_net.map(|p| (peak - p).max(0.0));
    let previous_max = old.and_then(|p| p.max_drawdown);
    let max_drawdown = match (previous_max, drawdown) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, None) => a,
        (None, b) => b,
    };
    let high_water = pnl.total_net.map_or(peak, |p| peak.max(p));
    let point = CurvePoint {
        pnl,
        drawdown,
        max_drawdown,
        high_water,
    };
    if points.last().is_some_and(|p| {
        p.pnl.timestamp_ns / 1_000_000_000 == point.pnl.timestamp_ns / 1_000_000_000
    }) {
        *points.last_mut().unwrap() = point;
    } else {
        points.push(point);
    }
}
