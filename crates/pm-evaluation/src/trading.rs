use crate::{Result, samples::Settlement};
use anyhow::ensure;
use pm_contracts::{OrderSide, Outcome};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Fill {
    pub id: String,
    pub order_id: String,
    pub slug: String,
    pub timestamp_ns: i64,
    pub outcome: Outcome,
    pub side: OrderSide,
    pub quantity: f64,
    pub price: f64,
    /// null 表示费用不可用，不能默认为零。费用已经转换为账本计价币种。
    pub fee: Option<f64>,
    pub fee_currency: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TradeMarketReport {
    pub slug: String,
    pub fill_count: usize,
    pub quantity: f64,
    pub cash_before_fees: f64,
    pub fee: Option<f64>,
    pub yes_quantity: f64,
    pub no_quantity: f64,
    pub gross_settlement_pnl: Option<f64>,
    pub net_settlement_pnl: Option<f64>,
    pub settlement_timestamp_ns: Option<i64>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TradingReport {
    pub currency: String,
    pub markets: Vec<TradeMarketReport>,
    pub gross_pnl: Option<f64>,
    pub net_pnl: Option<f64>,
    pub settled_markets: usize,
    pub pending_markets: usize,
    pub traded_markets: usize,
    pub quantity: f64,
    pub net_pnl_per_traded_share: Option<f64>,
    pub slug_equal_net_pnl_per_share: Option<f64>,
    pub settlement_max_drawdown: Option<f64>,
    pub mark_to_market_unavailable_reason: String,
}
pub fn evaluate(
    fills: &[Fill],
    settlements: &BTreeMap<String, Settlement>,
    currency: &str,
) -> Result<TradingReport> {
    let mut unique = BTreeMap::new();
    for f in fills {
        ensure!(
            !f.id.is_empty() && !f.slug.is_empty() && !f.order_id.is_empty(),
            "成交身份为空"
        );
        ensure!(
            f.quantity.is_finite() && f.quantity > 0.0 && (0.0..=1.0).contains(&f.price),
            "成交数量/价格无效"
        );
        ensure!(f.fee.is_none_or(f64::is_finite), "费用不是有限数值");
        ensure!(
            f.fee.is_none() || f.fee_currency == currency,
            "费用币种未转换，不能合计"
        );
        if let Some(old) = unique.insert(&f.id, f) {
            ensure!(old == f, "相同成交 ID 内容冲突");
        }
    }
    let mut grouped: BTreeMap<&str, Vec<&Fill>> = BTreeMap::new();
    for f in unique.values() {
        grouped.entry(&f.slug).or_default().push(f);
    }
    let mut markets = vec![];
    for (slug, mut fs) in grouped {
        fs.sort_by_key(|f| (f.timestamp_ns, &f.id));
        let mut cash = 0.0;
        let mut yes = 0.0;
        let mut no = 0.0;
        let mut fee = Some(0.0);
        let mut quantity = 0.0;
        for f in &fs {
            let q = if f.side == OrderSide::Buy {
                f.quantity
            } else {
                -f.quantity
            };
            cash -= q * f.price;
            quantity += f.quantity;
            if f.outcome == Outcome::Yes {
                yes += q;
            } else {
                no += q;
            }
            fee = fee.zip(f.fee).map(|(a, b)| a + b);
        }
        ensure!(
            yes >= -1e-9 && no >= -1e-9,
            "{}: 缺少初始库存/成交历史，不能计算完整收益",
            slug
        );
        let settlement = settlements.get(slug).filter(|s| s.finalised);
        let gross = settlement.map(|s| cash + yes * s.yes_value + no * (1.0 - s.yes_value));
        markets.push(TradeMarketReport {
            slug: slug.into(),
            fill_count: fs.len(),
            quantity,
            cash_before_fees: cash,
            fee,
            yes_quantity: yes,
            no_quantity: no,
            gross_settlement_pnl: gross,
            net_settlement_pnl: gross.zip(fee).map(|(p, f)| p - f),
            settlement_timestamp_ns: settlement.map(|s| s.confirmed_at_ns),
        });
    }
    Ok(aggregate(markets, currency))
}

pub fn aggregate(markets: Vec<TradeMarketReport>, currency: &str) -> TradingReport {
    let settled_markets = markets
        .iter()
        .filter(|m| m.gross_settlement_pnl.is_some())
        .count();
    let quantity = markets.iter().map(|m| m.quantity).sum::<f64>();
    let gross_pnl =
        (settled_markets > 0).then(|| markets.iter().filter_map(|m| m.gross_settlement_pnl).sum());
    let net_pnl = (settled_markets > 0
        && markets
            .iter()
            .filter(|m| m.gross_settlement_pnl.is_some())
            .all(|m| m.net_settlement_pnl.is_some()))
    .then(|| {
        markets
            .iter()
            .filter_map(|m| m.net_settlement_pnl)
            .sum::<f64>()
    });
    let settled_quantity = markets
        .iter()
        .filter(|m| m.gross_settlement_pnl.is_some())
        .map(|m| m.quantity)
        .sum::<f64>();
    let mut ledger = markets
        .iter()
        .filter_map(|m| {
            m.net_settlement_pnl
                .zip(m.settlement_timestamp_ns)
                .map(|(p, t)| (t, p))
        })
        .collect::<Vec<_>>();
    ledger.sort_by_key(|(t, _)| *t);
    let mut balances: BTreeMap<i64, f64> = BTreeMap::new();
    for (t, p) in ledger {
        *balances.entry(t).or_default() += p;
    }
    let mut balance: f64 = 0.0;
    let mut peak: f64 = 0.0;
    let mut drawdown: f64 = 0.0;
    for p in balances.values() {
        balance += p;
        peak = peak.max(balance);
        drawdown = drawdown.max(peak - balance);
    }
    TradingReport {
        currency: currency.into(),
        traded_markets: markets.len(),
        settled_markets,
        pending_markets: markets.len() - settled_markets,
        quantity,
        gross_pnl,
        net_pnl,
        net_pnl_per_traded_share: net_pnl
            .filter(|_| settled_quantity > 0.0)
            .map(|p| p / settled_quantity),
        slug_equal_net_pnl_per_share: net_pnl.map(|_| {
            markets
                .iter()
                .filter_map(|m| m.net_settlement_pnl.map(|p| p / m.quantity))
                .sum::<f64>()
                / settled_markets as f64
        }),
        settlement_max_drawdown: net_pnl.map(|_| drawdown),
        mark_to_market_unavailable_reason: "authoritative_equity_and_cashflows_not_supplied".into(),
        markets,
    }
}

/// 累计成交记录必须提供累计成交金额和累计费用，不能使用最终均价推算每次增量。
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CumulativeFills {
    orders: BTreeMap<String, (f64, f64, Option<f64>)>,
}
impl CumulativeFills {
    pub fn update(
        &mut self,
        order: &str,
        quantity: f64,
        notional: f64,
        fee: Option<f64>,
    ) -> Result<Option<(f64, f64, Option<f64>)>> {
        ensure!(
            quantity.is_finite() && notional.is_finite() && quantity >= 0.0 && notional >= 0.0,
            "无效累计成交"
        );
        let old = self
            .orders
            .get(order)
            .copied()
            .unwrap_or((0.0, 0.0, Some(0.0)));
        ensure!(
            quantity >= old.0 && notional >= old.1,
            "累计成交回退，需要显式修正事件"
        );
        if quantity == old.0 {
            ensure!(notional == old.1, "无增量成交却改变金额，需要修正");
            ensure!(fee == old.2, "无增量成交却改变费用，需要显式修正");
            return Ok(None);
        }
        self.orders.insert(order.into(), (quantity, notional, fee));
        Ok(Some((
            quantity - old.0,
            (notional - old.1) / (quantity - old.0),
            fee.zip(old.2).map(|(a, b)| a - b),
        )))
    }
}
