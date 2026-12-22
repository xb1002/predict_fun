use super::{
    account::Account,
    execution_state::{PredictExecutionState, PredictRecoveryRecord},
    fills::FeeAsset,
    settlement::{Entry, Phase},
};
use crate::{config::RuntimeConfig, recording::Recorder};
use alloy_primitives::U256;
use anyhow::{Context, Result, ensure};
use pm_contracts::{OrderSide, Validate, auxiliary::*};
use serde_json::json;
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct EconomicRecording {
    baseline_written: bool,
    inventory_sequence: u64,
    facts: BTreeMap<String, FillFact>,
}

pub(super) fn fill(
    c: &RuntimeConfig,
    run: &str,
    order: &PredictRecoveryRecord,
    id: &str,
    entry: &Entry,
) -> Result<FillFact> {
    let d = order
        .details
        .as_ref()
        .context("Predict audit order missing details")?;
    let fee = entry.actual_fee.or(entry.estimated_fee);
    let gross = entry.fact.as_ref().map_or(U256::ZERO, |f| f.gross);
    let value = entry.fact.as_ref().map_or(U256::ZERO, |f| f.value);
    let amount = fee.map_or(U256::ZERO, |f| f.amount);
    let fee_asset = fee.map_or(
        if d.intent.side == OrderSide::Buy {
            FeeAsset::Shares
        } else {
            FeeAsset::Collateral
        },
        |f| f.asset,
    );
    let cash = if fee_asset == FeeAsset::Collateral {
        if d.intent.side == OrderSide::Buy {
            value.checked_add(amount)
        } else {
            value.checked_sub(amount)
        }
        .context("Predict audit cash overflow")?
    } else {
        value
    };
    let fact = FillFact {
        schema_version: VERSION,
        identity: MarketKey {
            venue: Venue::Predict,
            network: c.predict_execution.network.chain_id().to_string(),
            product: format!("{}-5m", c.symbol),
            native_market_id: d.intent.market_id.clone(),
        },
        run: RunIdentity {
            instance_id: c.trader_id.clone(),
            run_id: run.into(),
        },
        client_order_id: order.client_order_id.clone(),
        order_hash: order
            .order_hash
            .clone()
            .context("Predict audit order hash missing")?,
        settlement_id: id.into(),
        revision: entry.revision.max(if entry.phase == Phase::Provisional {
            1
        } else {
            2
        }),
        stage: match entry.phase {
            Phase::Provisional => FillStage::Provisional,
            Phase::Confirmed => FillStage::Confirmed,
            Phase::Failed => FillStage::Failed,
        },
        outcome: if d.intent.outcome == pm_contracts::Outcome::Yes {
            "YES"
        } else {
            "NO"
        }
        .into(),
        side: if d.intent.side == OrderSide::Buy {
            "BUY"
        } else {
            "SELL"
        }
        .into(),
        gross_quantity_wei: gross.to_string(),
        net_quantity_wei: entry.net.to_string(),
        cash_wei: cash.to_string(),
        fee_wei: amount.to_string(),
        fee_asset: if fee_asset == FeeAsset::Shares {
            "shares"
        } else {
            "collateral"
        }
        .into(),
        fee_estimated: entry.phase == Phase::Provisional,
        is_maker: entry.fact.as_ref().map(|f| f.is_maker),
        economic_at_ns: entry.economic_at_ns,
        confirmed_at_ns: entry.confirmed_at_ns,
    };
    fact.validate()?;
    Ok(fact)
}

impl EconomicRecording {
    pub fn record(
        &mut self,
        r: &Recorder,
        c: &RuntimeConfig,
        run: &str,
        account: &mut Account,
        state: &mut PredictExecutionState,
        now: i64,
    ) -> Result<()> {
        ensure!(
            !account.projection_invalid,
            "Predict audit projection requires recovery"
        );
        if !self.baseline_written {
            if !account.baseline_verified || !account.ready {
                return Ok(());
            }
            for record in state.records().values() {
                if let Some(d) = &record.details {
                    for (id, entry) in &d.settlements {
                        if entry.fact.is_none() {
                            continue;
                        }
                        let fact = fill(c, run, record, id, entry)?;
                        self.facts.insert(fact.key(), fact);
                    }
                }
            }
            self.inventory_sequence = account
                .last_inventory_adjustment
                .as_ref()
                .map_or(0, |a| a.sequence);
            let baseline = AccountFact {
                schema_version: VERSION,
                run: RunIdentity {
                    instance_id: c.trader_id.clone(),
                    run_id: run.into(),
                },
                venue: Venue::Predict,
                sequence: self.inventory_sequence,
                coverage: self.facts.keys().cloned().collect(),
                positions_wei: account
                    .positions
                    .iter()
                    .map(|(t, q)| (t.clone(), q.to_string()))
                    .collect(),
                collateral_wei: Some(account.collateral.to_string()),
                observed_at_ns: now,
                cost_basis_known: account.positions.values().all(|q| *q == U256::ZERO),
                accounted_fills: self.facts.clone(),
            };
            r.record_critical(
                json!({"schema_version":1,"kind":"account_baseline","run_id":run,"data":baseline}),
            )?;
            // 当前基线已经包含启动恢复，不能把 journal 重播当新成交。
            state.drain_audit();
            self.baseline_written = true;
        }
        for record in state.drain_audit() {
            let Some(d) = &record.details else {
                continue;
            };
            let status = serde_json::to_value(d.order_status)?
                .as_str()
                .context("Predict audit status invalid")?
                .to_owned();
            r.record_critical(json!({"schema_version":1,"kind":"order_state","run_id":run,"instance_id":c.trader_id,"market_id":d.intent.market_id,"intent":d.intent,"timestamp_ns":record.updated_at_ns,"order_hash":record.order_hash,
                "verification_required":d.verification_required,"settlement_evidence":d.settlements.iter().map(|(id,e)| (id.clone(),e.evidence.clone())).collect::<BTreeMap<_,_>>(),"data":OrderFact {market_id:d.intent.market_id.clone(),client_order_id:record.client_order_id.clone(),status,cumulative_net_quantity_wei:Some(d.net_filled_wei.clone()),reported_quantity:None}}))?;
            for (id, entry) in &d.settlements {
                if entry.fact.is_none() {
                    continue;
                }
                let fact = fill(c, run, &record, id, entry)?;
                let key = fact.key();
                if let Some(old) = self.facts.get(&key) {
                    if old.revision > fact.revision {
                        continue;
                    }
                    if old.revision == fact.revision {
                        ensure!(*old == fact, "Predict audit conflicting fill version");
                        continue;
                    }
                }
                r.record_critical(json!({"schema_version":1,"kind":"fill_fact","run_id":run,"timestamp_ns":record.updated_at_ns,"data":fact}))?;
                self.facts.insert(key, fact);
            }
        }
        if let Some(events) = &mut account.inventory_events {
            for adjustment in std::mem::take(events) {
                if adjustment.sequence <= self.inventory_sequence {
                    continue;
                }
                let data = AccountFact {
                    schema_version: VERSION,
                    run: RunIdentity {
                        instance_id: c.trader_id.clone(),
                        run_id: run.into(),
                    },
                    venue: Venue::Predict,
                    sequence: adjustment.sequence,
                    coverage: adjustment
                        .covered_settlements
                        .iter()
                        .map(|(h, s)| format!("{h}:{s}"))
                        .chain(adjustment.covered_external_fills.keys().cloned())
                        .collect(),
                    positions_wei: adjustment
                        .target
                        .iter()
                        .map(|(t, q)| (t.clone(), q.to_string()))
                        .collect(),
                    collateral_wei: Some(adjustment.target_collateral.to_string()),
                    observed_at_ns: now,
                    cost_basis_known: false,
                    accounted_fills: self
                        .facts
                        .iter()
                        .filter(|(_, f)| {
                            adjustment.covered_settlements.contains(&(
                                f.order_hash.to_ascii_lowercase(),
                                f.settlement_id.clone(),
                            ))
                        })
                        .map(|(k, f)| (k.clone(), f.clone()))
                        .collect(),
                };
                r.record_critical(json!({"schema_version":1,"kind":"inventory_adjustment","run_id":run,"timestamp_ns":now,"data":data,"evidence":adjustment}))?;
                self.inventory_sequence = adjustment.sequence;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        account_stream::WalletEvent,
        execution_config::PredictWalletMode,
        execution_state::{OrderDetails, PredictStateIdentity, RecoveryStatus},
        inventory::InventoryAdjustment,
    };
    use super::*;
    use std::io::{BufRead, BufReader};
    fn config() -> RuntimeConfig {
        serde_json::from_value(json!({"venue":"predict","dataConfig":"unused","rvArtifact":"unused","pricingArtifact":"unused","modelKind":"har_fhs","traderId":"AUX-001"})).unwrap()
    }
    fn record() -> PredictRecoveryRecord {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../pm-contracts/tests/fixtures/python_contracts.json"
        ))
        .unwrap();
        let mut intent: pm_contracts::TradeIntent =
            serde_json::from_value(fixture["TradeIntent"].clone()).unwrap();
        intent.side = OrderSide::Buy;
        intent.outcome = pm_contracts::Outcome::Yes;
        intent.market_id = "123".into();
        intent.quantity = 1.3;
        intent.limit_price = Some(0.962);
        PredictRecoveryRecord {
            schema_version: 1,
            updated_at_ns: 1,
            client_order_id: "local-order".into(),
            order_hash: Some(
                "0x7d1b09420981b5de1975a8ae71f7cd4fe090ebd2b6ddcccb7472fe6068fd4082".into(),
            ),
            status: RecoveryStatus::Accepted,
            details: Some(OrderDetails {
                execution_evidence: Default::default(),
                submitted_session: 0,
                approval_scope: vec![],
                verification_required: None,
                intent,
                token_id: "1".into(),
                maker_amount: "1250600000000000000".into(),
                taker_amount: "1300000000000000000".into(),
                created_at_ns: 1,
                order_id: Some("6765119269".into()),
                filled_wei: "0".into(),
                net_filled_wei: "0".into(),
                applied_settlement_ids: vec![],
                fee_rate_bps: Some(200),
                settlements: BTreeMap::new(),
                order_status: pm_contracts::OrderEventStatus::Accepted,
                pending_cancel: false,
                rejection_reason: None,
            }),
        }
    }
    fn event(success: bool) -> super::super::settlement::Event {
        let text = if success {
            include_str!("../../../tests/fixtures/predict-success.json")
        } else {
            include_str!("../../../tests/fixtures/predict-submitted.json")
        };
        WalletEvent::parse(serde_json::from_str(text).unwrap())
            .unwrap()
            .execution()
            .unwrap()
            .unwrap()
    }
    #[test]
    fn captured_fees_keep_gross_cash_and_original_time_through_finalization() {
        let c = config();
        let original = record();
        let submitted = event(false);
        let id = &submitted.settlement_id;
        let (provisional, _) = super::super::settlement::reduce(&original, &submitted, 100)
            .unwrap()
            .unwrap();
        let p = fill(
            &c,
            "run",
            &provisional,
            id,
            &provisional.details.as_ref().unwrap().settlements[id],
        )
        .unwrap();
        let confirmed = event(true);
        let (finalized, _) = super::super::settlement::reduce(&provisional, &confirmed, 200)
            .unwrap()
            .unwrap();
        let f = fill(
            &c,
            "run",
            &finalized,
            id,
            &finalized.details.as_ref().unwrap().settlements[id],
        )
        .unwrap();
        assert_eq!(p.cash_wei, "1250600000000000000");
        assert_eq!(f.cash_wei, p.cash_wei);
        assert_eq!(f.gross_quantity_wei, "1300000000000000000");
        assert_eq!(f.fee_asset, "shares");
        assert_eq!(
            U256::from_str_radix(&f.net_quantity_wei, 10).unwrap(),
            U256::from_str_radix(&f.gross_quantity_wei, 10).unwrap()
                - U256::from_str_radix(&f.fee_wei, 10).unwrap()
        );
        assert_eq!(f.economic_at_ns, Some(1_793_509_392_765_000_000));
        assert_eq!(f.economic_at_ns, p.economic_at_ns);
        assert_eq!((p.revision, f.revision), (1, 2));
        assert_eq!(p.key(), f.key());
        let mut failure = event(true);
        failure.phase = Phase::Failed;
        failure.fact = None;
        failure.fee = None;
        let (isolated, _) = super::super::settlement::reduce(&finalized, &failure, 250)
            .unwrap()
            .unwrap();
        let q = fill(
            &c,
            "run",
            &isolated,
            id,
            &isolated.details.as_ref().unwrap().settlements[id],
        )
        .unwrap();
        assert_eq!(q, f);
        failure.source = super::super::settlement::Source::Venue;
        let (voided, _) = super::super::settlement::reduce(&isolated, &failure, 260)
            .unwrap()
            .unwrap();
        let v = fill(
            &c,
            "run",
            &voided,
            id,
            &voided.details.as_ref().unwrap().settlements[id],
        )
        .unwrap();
        assert_eq!(v.key(), f.key());
        assert_eq!(v.net_quantity_wei, "0");
        assert_eq!(v.revision, 3);
        assert_eq!(v.economic_at_ns, f.economic_at_ns);
        assert!(
            super::super::settlement::reduce(&finalized, &submitted, 300)
                .unwrap()
                .is_none()
        );
        assert!(
            super::super::settlement::reduce(&finalized, &confirmed, 300)
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn baseline_and_every_inventory_sequence_are_recorded_without_replay_fills() {
        let t = tempfile::tempdir().unwrap();
        let identity = PredictStateIdentity {
            schema_version: 2,
            wallet_mode: PredictWalletMode::Eoa,
            chain_id: 56,
            wallet_address: format!("0x{}", "11".repeat(20)),
            maker_address: format!("0x{}", "11".repeat(20)),
            trader_id: "AUX-001".into(),
        };
        let mut state = PredictExecutionState::open(t.path(), &identity).unwrap();
        let original = record();
        state.append(&original).unwrap();
        state.enable_audit();
        let mut account = Account::default();
        account.ready = true;
        account.baseline_verified = true;
        account.updated_at_ns = 1;
        account.collateral = U256::from(5_000_000_000_000_000_000u64);
        account
            .positions
            .insert("1".into(), U256::from(3_000_000_000_000_000_000u64));
        let path = t.path().join("runtime.jsonl");
        let mut r = Recorder::start(&path).unwrap();
        let mut audit = EconomicRecording::default();
        let c = config();
        audit
            .record(&r, &c, "first", &mut account, &mut state, 10)
            .unwrap();
        let submitted = event(false);
        let (next, _) = super::super::settlement::reduce(&original, &submitted, 20)
            .unwrap()
            .unwrap();
        state.append(&next).unwrap();
        account
            .apply_transition(&original, &next, &submitted.settlement_id)
            .unwrap();
        audit
            .record(&r, &c, "first", &mut account, &mut state, 20)
            .unwrap();
        let positions = account.positions.clone();
        let collateral = account.collateral;
        account.inventory_events = Some(
            (1..=2)
                .map(|sequence| InventoryAdjustment {
                    sequence,
                    account: alloy_primitives::Address::ZERO,
                    block: super::super::rpc::ConfirmedBlock {
                        number: U256::from(1),
                        hash: alloy_primitives::B256::ZERO,
                    },
                    previous: positions.clone(),
                    target: positions.clone(),
                    previous_collateral: collateral,
                    target_collateral: collateral,
                    reason: "verified_test".into(),
                    covered_settlements: Default::default(),
                    covered_external_fills: Default::default(),
                    zero_payout_balances: Default::default(),
                    position_markets: Default::default(),
                })
                .collect(),
        );
        audit
            .record(&r, &c, "first", &mut account, &mut state, 30)
            .unwrap();
        let mut restarted = EconomicRecording::default();
        restarted
            .record(&r, &c, "second", &mut account, &mut state, 40)
            .unwrap();
        r.close().unwrap();
        let rows: Vec<serde_json::Value> =
            BufReader::new(pm_archive::input::open(&path).unwrap().reader)
                .lines()
                .map(|l| serde_json::from_str(&l.unwrap()).unwrap())
                .collect();
        assert_eq!(rows.iter().filter(|r| r["kind"] == "fill_fact").count(), 1);
        let adjustments: Vec<_> = rows
            .iter()
            .filter(|r| r["kind"] == "inventory_adjustment")
            .map(|r| r["data"]["sequence"].as_u64().unwrap())
            .collect();
        assert_eq!(adjustments, [1, 2]);
        let baseline = rows
            .iter()
            .find(|r| r["kind"] == "account_baseline")
            .unwrap();
        assert_eq!(
            baseline["data"]["positions_wei"]["1"],
            "3000000000000000000"
        );
        assert_eq!(baseline["data"]["cost_basis_known"], false);
    }
}
