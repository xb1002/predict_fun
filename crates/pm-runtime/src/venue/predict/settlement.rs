//! Predict 的逐笔结算阶段；共享订单层仅接收累计净量及显式校正。
use super::{
    account::{integer, net_filled, terminal, units},
    execution_state::{PredictRecoveryRecord, RecoveryStatus},
    fills::{FillFee, estimate_fee, normalize_fill},
};
use alloy_primitives::U256;
use anyhow::{Context, Result, ensure};
use pm_contracts::{
    FillCorrection, FillCorrectionReason, OrderEventStatus, OrderSide, OrderUpdate,
};
use serde::{Deserialize, Serialize};

pub(super) const TERMINAL_FACT_CONFLICT: &str = "Predict terminal fill facts conflict";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum Phase {
    Provisional,
    Confirmed,
    Failed,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Fact {
    pub gross: U256,
    pub price: U256,
    pub value: U256,
    pub is_maker: bool,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub enum Source {
    #[default]
    Legacy,
    Stream,
    Wallet,
    Venue,
}

impl Source {
    pub fn authoritative(self) -> bool {
        matches!(self, Self::Venue | Self::Wallet)
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    #[serde(default)]
    pub reported_terminal: Option<Phase>,
    pub source: Source,
    pub session: i64,
    pub verified: Option<Phase>,
    pub quarantine: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    #[serde(default)]
    pub evidence: Evidence,
    #[serde(default)]
    pub revision: u64,
    pub phase: Phase,
    pub fact: Option<Fact>,
    pub net: U256,
    pub estimated_fee: Option<FillFee>,
    pub actual_fee: Option<FillFee>,
    #[serde(default)]
    pub economic_at_ns: Option<i64>,
    #[serde(default)]
    pub confirmed_at_ns: Option<i64>,
}

pub struct Event {
    pub source: Source,
    pub session: i64,
    pub timestamp_ns: Option<i64>,
    pub settlement_id: String,
    pub order_id: String,
    pub order_hash: String,
    pub side: OrderSide,
    pub phase: Phase,
    pub fact: Option<Fact>,
    pub fee: Option<FillFee>,
}

pub fn reduce(
    record: &PredictRecoveryRecord,
    event: &Event,
    now: i64,
) -> Result<Option<(PredictRecoveryRecord, OrderUpdate)>> {
    let d = record
        .details
        .as_ref()
        .context("Predict settlement details missing")?;
    ensure!(
        !event.settlement_id.is_empty()
            && !event.order_id.is_empty()
            && record
                .order_hash
                .as_deref()
                .is_some_and(|h| h.eq_ignore_ascii_case(&event.order_hash))
            && event.side == d.intent.side
            && d.order_id.as_deref().is_none_or(|id| id == event.order_id),
        "Predict settlement identity mismatch"
    );
    let old = d.settlements.get(&event.settlement_id);
    if old.is_none() && d.applied_settlement_ids.contains(&event.settlement_id) {
        return Ok(None);
    }
    if let Some(old) = old {
        if old
            .evidence
            .reported_terminal
            .is_some_and(|phase| phase != event.phase)
            && event.phase != Phase::Provisional
            && event.source.authoritative()
        {
            anyhow::bail!("Predict conflicting authenticated terminal evidence");
        }
        if let Some(verified) = old.evidence.verified {
            if event.phase == Phase::Provisional || !event.source.authoritative() {
                return Ok(None);
            }
            ensure!(
                verified == event.phase
                    && (event.fact.is_none() && event.phase == Phase::Failed
                        || old.fact == event.fact)
                    && old.actual_fee == event.fee,
                "Predict conflicting venue settlement terminal evidence"
            );
            return Ok(None);
        }
        if !event.source.authoritative() {
            if old.evidence.quarantine.is_some() {
                return Ok(None);
            }
            if event.phase == Phase::Provisional && old.phase != Phase::Provisional {
                return Ok(None);
            }
        }
    }
    if event.source == Source::Wallet {
        ensure!(
            old.and_then(|o| o.fact.as_ref())
                .zip(event.fact.as_ref())
                .is_none_or(|(a, b)| a == b),
            "Predict conflicting settlement execution facts"
        );
    }
    if !event.source.authoritative()
        && (event.phase == Phase::Failed
            || old.is_some_and(|o| o.phase == Phase::Failed || o.evidence.source == Source::Legacy)
            || old.is_some_and(|o| {
                event
                    .fact
                    .as_ref()
                    .zip(o.fact.as_ref())
                    .is_some_and(|(a, b)| a != b)
            })
            || old.is_some_and(|o| {
                o.phase == Phase::Confirmed
                    && event.phase == Phase::Confirmed
                    && o.actual_fee != event.fee
            }))
    {
        return quarantine(
            record,
            &event.settlement_id,
            "stream evidence requires venue verification",
            event.session,
            now,
        )
        .map(Some);
    }
    if old.is_some_and(|o| o.phase == event.phase && o.actual_fee == event.fee)
        && !event.source.authoritative()
    {
        return Ok(None);
    }
    let fact = event
        .fact
        .clone()
        .or_else(|| old.and_then(|v| v.fact.clone()));
    let mut estimated_fee = old.and_then(|v| v.estimated_fee);
    let net = if event.phase == Phase::Failed {
        U256::ZERO
    } else {
        let f = fact.as_ref().context("Predict execution facts missing")?;
        ensure!(
            f.gross > U256::ZERO && f.value > U256::ZERO,
            "Predict zero execution quantity or value"
        );
        ensure!(
            f.price > U256::ZERO && f.price < U256::from(1_000_000_000_000_000_000u64),
            "Predict execution price invalid"
        );
        ensure!(
            event
                .timestamp_ns
                .or_else(|| old.and_then(|e| e.economic_at_ns))
                .is_some_and(|t| t > 0),
            "Predict execution time missing or invalid"
        );
        let fee = if event.phase == Phase::Confirmed {
            event.fee.context("Predict confirmed fee missing")?
        } else {
            let fee = estimate_fee(
                event.side,
                f.gross,
                f.price,
                d.fee_rate_bps
                    .context("Predict legacy order has no fee rate")?,
                f.is_maker,
            )?;
            estimated_fee = Some(fee);
            fee
        };
        normalize_fill(event.side, f.gross, fee)?.net_outcome_shares
    };
    let old_net = old.map_or(U256::ZERO, |v| v.net);
    let old_gross = old
        .filter(|v| v.phase != Phase::Failed)
        .and_then(|v| v.fact.as_ref())
        .map_or(U256::ZERO, |f| f.gross);
    let new_gross = if event.phase == Phase::Failed {
        U256::ZERO
    } else {
        fact.as_ref().unwrap().gross
    };
    let previous_net = net_filled(d)?;
    let gross = integer(&d.filled_wei)?
        .checked_sub(old_gross)
        .and_then(|v| v.checked_add(new_gross))
        .context("Predict gross settlement overflow")?;
    let cumulative_net = previous_net
        .checked_sub(old_net)
        .and_then(|v| v.checked_add(net))
        .context("Predict net settlement overflow")?;
    let amount = integer(if event.side == OrderSide::Buy {
        &d.taker_amount
    } else {
        &d.maker_amount
    })?;
    ensure!(
        gross <= amount,
        "Predict gross settlement exceeds order amount"
    );
    let correction = old.is_some_and(|e| e.net != net || e.phase != event.phase);
    let entry = Entry {
        evidence: Evidence {
            reported_terminal: (event.source.authoritative() && event.phase != Phase::Provisional)
                .then_some(event.phase),
            source: event.source,
            session: event.session,
            verified: (event.source.authoritative() && event.phase != Phase::Provisional)
                .then_some(event.phase),
            quarantine: None,
        },
        revision: old
            .map_or(0, |e| {
                e.revision
                    .max(if e.phase == Phase::Provisional { 1 } else { 2 })
            })
            .checked_add(1)
            .context("Predict settlement revision overflow")?,
        phase: event.phase,
        fact,
        net,
        estimated_fee,
        actual_fee: event.fee,
        economic_at_ns: old.and_then(|e| e.economic_at_ns).or(event.timestamp_ns),
        confirmed_at_ns: if event.phase == Phase::Confirmed {
            old.and_then(|e| e.confirmed_at_ns).or(event.timestamp_ns)
        } else {
            None
        },
    };
    let mut next = record.clone();
    let d = next.details.as_mut().unwrap();
    if event.phase != Phase::Failed {
        d.execution_evidence.execution_semantics_version = Some(2);
        d.execution_evidence.accepted_source = Some("execution_fact".into());
        d.execution_evidence.accepted_at_ns.get_or_insert(now);
    }
    d.order_id = Some(event.order_id.clone());
    d.filled_wei = gross.to_string();
    d.net_filled_wei = cumulative_net.to_string();
    d.settlements.insert(event.settlement_id.clone(), entry);
    if event.source.authoritative()
        && old
            .and_then(|e| e.evidence.quarantine.as_ref())
            .is_some_and(|reason| d.verification_required.as_ref() == Some(reason))
        && d.settlements
            .values()
            .all(|e| e.evidence.quarantine.is_none())
    {
        d.verification_required = None;
    }
    if event.phase == Phase::Confirmed && !d.applied_settlement_ids.contains(&event.settlement_id) {
        d.applied_settlement_ids.push(event.settlement_id.clone());
    }
    if !terminal(record.status) && event.phase != Phase::Failed {
        d.order_status = if gross == amount {
            OrderEventStatus::Filled
        } else {
            OrderEventStatus::PartiallyFilled
        };
        next.status = if gross == amount {
            RecoveryStatus::Filled
        } else {
            RecoveryStatus::Accepted
        };
        if gross == amount {
            d.pending_cancel = false;
        }
    }
    if event.phase == Phase::Failed && record.status == RecoveryStatus::Filled && gross < amount {
        // 全额撮合的回报可能抢在 HTTP removed 前到达。结算失败只回滚成交，
        // 已被移除的订单没有可重新挂回的余量。
        if d.execution_evidence
            .last_command
            .as_ref()
            .is_some_and(|c| c.result == pm_contracts::ExecutionCommandResult::Succeeded)
        {
            next.status = RecoveryStatus::Canceled;
            d.order_status = OrderEventStatus::Canceled;
            d.pending_cancel = false;
        } else {
            next.status = RecoveryStatus::Accepted;
            // Maker 已在全额撮合时释放槽位，恢复的余量由执行层按原订单号撤回。
            d.pending_cancel |= d.intent.post_only;
            d.order_status = if gross.is_zero() {
                OrderEventStatus::Accepted
            } else {
                OrderEventStatus::PartiallyFilled
            };
        }
    }
    next.updated_at_ns = now;
    let mut update = order_update(&next, now)?;
    update.fill_correction = correction.then(|| FillCorrection {
        correction_id: format!(
            "{}:{:?}:{:?}",
            event.settlement_id, event.source, event.phase
        ),
        expected_filled_quantity: units(previous_net).expect("validated quantity"),
        reason: if event.phase == Phase::Failed {
            FillCorrectionReason::SettlementFailed
        } else {
            FillCorrectionReason::FeeFinalized
        },
    });
    Ok(Some((next, update)))
}

pub(crate) fn quarantine(
    record: &PredictRecoveryRecord,
    id: &str,
    reason: &str,
    session: i64,
    now: i64,
) -> Result<(PredictRecoveryRecord, OrderUpdate)> {
    let mut next = record.clone();
    let d = next
        .details
        .as_mut()
        .context("Predict missing quarantine order")?;
    d.verification_required = Some(reason.into());
    if !id.is_empty() {
        let e = d.settlements.entry(id.into()).or_insert(Entry {
            evidence: Evidence::default(),
            revision: 0,
            phase: Phase::Provisional,
            fact: None,
            net: U256::ZERO,
            estimated_fee: None,
            actual_fee: None,
            economic_at_ns: None,
            confirmed_at_ns: None,
        });
        e.evidence.quarantine = Some(reason.into());
        e.evidence.session = session;
    }
    if &next != record {
        next.updated_at_ns = now;
    }
    let mut update = order_update(&next, now)?;
    update.reason = reason.into();
    Ok((next, update))
}

pub(super) fn order_update(record: &PredictRecoveryRecord, now: i64) -> Result<OrderUpdate> {
    let d = record
        .details
        .as_ref()
        .context("Predict missing order details")?;
    Ok(OrderUpdate {
        market_id: d.intent.market_id.clone(),
        instrument_id: d.intent.instrument_id.clone(),
        client_order_id: record.client_order_id.clone(),
        status: d.order_status,
        ts_event_ns: now,
        ts_init_ns: now,
        filled_quantity: units(net_filled(d)?)?,
        fill_correction: None,
        average_fill_price: None,
        reason: String::new(),
    })
}
