use super::{
    account::{Account, terminal},
    account_stream::{AccountStream, AccountStreamMessage},
    execution::{PredictExecutionAssembly, assemble},
    execution_config::{PredictExecutionConfig, ProcessSecretProvider},
    rate_limit::{RateLimited, Route},
    rest::{OrderIdentity, PredictRest},
    rpc::PredictRpc,
    wallet::WalletExecution,
};
use crate::telemetry;
use alloy_primitives::U256;
use anyhow::{Context, Result, ensure};
use pm_contracts::{
    MarketContext, OrderKind, OrderSide, OrderUpdate, Outcome, PositionEffect, TradeIntent,
};
use pm_market_data::sources::predict::PredictMarket;
use pm_nautilus::venue::predict::{chain, orders::ExecutionMarket};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[path = "requests.rs"]
mod requests;

#[cfg(test)]
#[path = "recovery_tests.rs"]
mod recovery_tests;

pub(super) const INSUFFICIENT_COLLATERAL: &str =
    "predict_validation:create_order_insufficient_collateral_balance";

struct PreparingQuote {
    market_id: String,
    side: OrderSide,
    outcome: Outcome,
    quantity: f64,
    post_only: bool,
    reserved_price: Option<f64>,
}

pub struct Session {
    requests: tokio::task::JoinSet<requests::Response>,
    ladder: Option<requests::LadderQueue>,
    ready_request: Option<Result<requests::Response, tokio::task::JoinError>>,
    pending_submit_batches: usize,
    pending_cancel_results: usize,
    command_updates: std::collections::VecDeque<pm_contracts::ExecutionCommandUpdate>,
    lock_deadlines: BTreeMap<String, (i64, Instant)>,
    cancel_backoff: BTreeMap<String, requests::CancelGate>,
    failed_cancels: std::collections::BTreeSet<String>,
    removed_quotes: BTreeMap<String, (String, Outcome, Instant)>,
    released_slots: std::collections::BTreeSet<String>,
    closing: bool,
    pub assembly: PredictExecutionAssembly,
    pub rest: PredictRest,
    pub rpc: PredictRpc,
    pub account: Account,
    wallet: WalletExecution,
    config: PredictExecutionConfig,
    pub markets: BTreeMap<String, ExecutionMarket>,
    instruments: BTreeMap<String, std::sync::Arc<PredictMarket>>,
    preparing: std::collections::BTreeSet<String>,
    preparing_quotes: BTreeMap<String, PreparingQuote>,
    sequence: u64,
    last_refresh: Instant,
    maker_balance_rejected_at: Option<Instant>,
    ledgers: BTreeMap<String, pm_nautilus::ledger::ExecutionLedger>,
    cancel_policy: pm_control::GtcSettings,
    manual_cancels: bool,
    account_stream: Option<AccountStream>,
    refresh_deferred: bool,
    recovery_task: Option<tokio::task::JoinHandle<Result<super::recovery::ReadSnapshot>>>,
    ready_recovery: Option<Result<Result<super::recovery::ReadSnapshot>, tokio::task::JoinError>>,
    recovery_revision: u64,
    revision: u64,
    retry: super::recovery::Backoff,
    reauth_attempted: bool,
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::{
        execution_config::SecretProvider,
        execution_state::{OrderDetails, PredictRecoveryRecord, RecoveryStatus},
    };
    use super::*;
    use pm_contracts::OrderEventStatus;
    use serde_json::json;

    struct Secrets(bool);
    impl SecretProvider for Secrets {
        fn get(&self, name: &str) -> Result<Option<String>> {
            Ok(match name {
                "PREDICT_WALLET_MODE" => {
                    Some(if self.0 { "predict_account" } else { "eoa" }.into())
                }
                "PREDICT_ACCOUNT_ADDRESS" if self.0 => {
                    Some("0x1111111111111111111111111111111111111111".into())
                }
                "PREDICT_PRIVATE_KEY" => Some(format!("0x{:064x}", 1)),
                "PREDICT_RPC_URL" => Some("https://rpc.invalid".into()),
                "PREDICT_API_KEY" => Some("fixture-key".into()),
                "PREDICT_API_JWT" => None,
                _ => panic!("unexpected credential namespace"),
            })
        }
    }

    pub(in crate::venue::predict) fn fixture(
        maker: bool,
        dry_run: bool,
    ) -> (Session, tempfile::TempDir) {
        fixture_mode(maker, dry_run, false)
    }

    fn fixture_mode(maker: bool, dry_run: bool, account: bool) -> (Session, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let config: crate::config::RuntimeConfig=serde_json::from_value(json!({
            "venue":"predict","modelKind":"har_fhs","dataConfig":"unused","rvArtifact":"unused","pricingArtifact":"unused",
            "predictExecution":{"enabled":true,"walletAddress":"0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf","stateDir":dir.path(),"dryRun":dry_run}
        })).unwrap();
        let mut assembly = assemble(&config, &Secrets(account)).unwrap().unwrap();
        assembly.state.session_id = 0;
        let wallet = WalletExecution::new(&config.predict_execution, &assembly.secrets).unwrap();
        (
            Session {
                requests: Default::default(),
                ready_request: None,
                ladder: None,
                pending_submit_batches: 0,
                pending_cancel_results: 0,
                command_updates: Default::default(),
                lock_deadlines: Default::default(),
                cancel_backoff: Default::default(),
                failed_cancels: Default::default(),
                removed_quotes: Default::default(),
                released_slots: Default::default(),
                closing: false,
                assembly,
                rest: PredictRest::mock("http://127.0.0.1:1".into()),
                rpc: PredictRpc::mock("http://127.0.0.1:1".into(), 56),
                account: {
                    let mut account = Account::default();
                    account.baseline_verified = true;
                    account
                },
                wallet,
                config: config.predict_execution,
                markets: BTreeMap::new(),
                instruments: BTreeMap::new(),
                preparing: Default::default(),
                preparing_quotes: Default::default(),
                sequence: 1,
                last_refresh: Instant::now(),
                maker_balance_rejected_at: None,
                ledgers: BTreeMap::new(),
                cancel_policy: pm_control::GtcSettings {
                    cancel_mode: pm_contracts::GtcCancelMode::OnAckOnly,
                    cancel_after_ms: 300,
                    cancel_retry_interval_ms: 200,
                },
                manual_cancels: maker,
                account_stream: None,
                refresh_deferred: false,
                recovery_task: None,
                ready_recovery: None,
                recovery_revision: 0,
                revision: 0,
                retry: Default::default(),
                reauth_attempted: false,
            },
            dir,
        )
    }

    fn order(id: &str) -> PredictRecoveryRecord {
        let intent=serde_json::from_value(json!({"market_id":"123","instrument_id":"yes","outcome":"YES","side":"BUY","order_kind":"LIMIT","time_in_force":"GTC","quantity":10.,"quantity_unit":"BASE","limit_price":0.4,"post_only":false,"position_effect":"OPEN_OR_INCREASE","valid_until_ns":null,"reason":"fixture"})).unwrap();
        PredictRecoveryRecord {
            schema_version: 1,
            updated_at_ns: 2,
            client_order_id: id.into(),
            order_hash: Some(format!(
                "0x{}",
                if id == "c-1" { "ab" } else { "cd" }.repeat(32)
            )),
            status: RecoveryStatus::Accepted,
            details: Some(OrderDetails {
                execution_evidence: super::super::execution_state::ExecutionEvidence {
                    accepted_source: Some("execution_fact".into()),
                    accepted_at_ns: Some(2),
                    ..Default::default()
                },
                submitted_session: 0,
                approval_scope: vec![],
                verification_required: None,
                intent,
                token_id: "123".into(),
                maker_amount: "4000000000000000000".into(),
                taker_amount: "10000000000000000000".into(),
                created_at_ns: 1,
                order_id: Some(id.into()),
                filled_wei: "3000000000000000000".into(),
                net_filled_wei: "3000000000000000000".into(),
                applied_settlement_ids: vec![],
                fee_rate_bps: Some(200),
                settlements: Default::default(),
                order_status: OrderEventStatus::PartiallyFilled,
                pending_cancel: false,
                rejection_reason: None,
            }),
        }
    }

    pub(super) fn capture_fixture() -> (
        Session,
        tempfile::TempDir,
        serde_json::Value,
        serde_json::Value,
    ) {
        capture_fixture_mode(false)
    }

    #[tokio::test]
    async fn execution_semantics_observation_uses_real_cancel_entry() {
        use axum::{
            Json, Router,
            routing::{get, post},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let removals = Arc::new(AtomicUsize::new(0));
        let lookups = Arc::new(AtomicUsize::new(0));
        let remove_hits = removals.clone();
        let lookup_hits = lookups.clone();
        let app = Router::new()
            .route("/v1/orders/remove", post(move |Json(body): Json<serde_json::Value>| {
                let hits = remove_hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"success":true,"removed":[],"noop":[],"rejected":body["data"]["ids"]}))
                }
            }))
            .route("/v1/orders/{hash}", get(move || {
                let hits = lookup_hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (axum::http::StatusCode::NOT_FOUND, Json(json!({"success":false,"error":"not_found"})))
                }
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (mut session, _dir, _, _) = capture_fixture();
        session.rest = PredictRest::mock(base);
        session.sync_orders(&[]).unwrap();
        let ready_before = session.ready(pm_market_data::time::now_ns());
        session.cancel("c-1").await.unwrap();
        let d = session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap();
        assert!(d.pending_cancel);
        assert!(!terminal(session.assembly.state.records()["c-1"].status));
        assert!(session.ready(pm_market_data::time::now_ns()));
        assert_eq!(lookups.load(Ordering::SeqCst), 0);
        let command = d.execution_evidence.last_command.as_ref().unwrap();
        assert_eq!(
            command.result,
            pm_contracts::ExecutionCommandResult::Rejected
        );
        assert_eq!(command.reason, "locked");
        let json = serde_json::to_value(command).unwrap();
        assert_eq!(json["result"], "rejected");
        assert_eq!(session.ledgers["123"].orders()["c-1"].cancel_attempts, 1);
        println!(
            "cancel_observation ready_before={ready_before} ready_after={} removal_requests={} lookup_requests={} status={:?}",
            session.ready(pm_market_data::time::now_ns()),
            removals.load(Ordering::SeqCst),
            lookups.load(Ordering::SeqCst),
            d.order_status
        );
        server.abort();
    }

    pub(super) fn capture_fixture_mode(
        account: bool,
    ) -> (
        Session,
        tempfile::TempDir,
        serde_json::Value,
        serde_json::Value,
    ) {
        let submitted: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/predict-submitted.json"
        ))
        .unwrap();
        let success =
            serde_json::from_str(include_str!("../../../tests/fixtures/predict-success.json"))
                .unwrap();
        let (mut session, dir) = fixture_mode(true, false, account);
        let mut record = order("c-1");
        record.order_hash = Some(submitted["orderHash"].as_str().unwrap().into());
        let d = record.details.as_mut().unwrap();
        d.order_id = Some(submitted["orderId"].as_str().unwrap().into());
        d.intent.quantity = 1.3;
        d.intent.limit_price = Some(0.962);
        d.taker_amount = "1300000000000000000".into();
        d.maker_amount = "1250600000000000000".into();
        d.filled_wei = "0".into();
        d.net_filled_wei = "0".into();
        d.order_status = OrderEventStatus::Accepted;
        session.assembly.state.append(&record).unwrap();
        session.account.collateral = super::super::account::integer("5000000000000000000").unwrap();
        session.account.ready = true;
        session.account.updated_at_ns = pm_market_data::time::now_ns();
        session
            .account
            .recompute_available(&session.assembly.state)
            .unwrap();
        (session, dir, submitted, success)
    }

    #[tokio::test]
    async fn unsupported_capability_denied_before_network_or_reservation() {
        let (mut session, _dir) = fixture(false, false);
        let context = serde_json::from_value(json!({
            "market_id":"123", "symbol":"BTC", "yes_instrument_id":"yes", "no_instrument_id":"no", "start_ns":1, "expiry_ns":60_000_000_000i64, "strike":100.
        }));
        let mut intent = order("c-1").details.unwrap().intent;
        let context: MarketContext = context.unwrap();
        for (tif, post_only) in [
            (pm_contracts::TimeInForce::Ioc, false),
            (pm_contracts::TimeInForce::Fok, false),
        ] {
            intent.time_in_force = tif;
            intent.post_only = post_only;
            let (_, update) = session.submit(&intent, &context).await.unwrap();
            let update = update.unwrap();
            assert_eq!(update.status, OrderEventStatus::Denied);
            assert_eq!(update.reason, "unsupported_combination");
            assert!(session.assembly.state.records().values().all(|r| {
                r.order_hash.is_none()
                    && r.details
                        .as_ref()
                        .is_some_and(|d| d.order_status == OrderEventStatus::Denied)
            }));
            assert!(session.ledgers.is_empty());
        }
    }

    #[test]
    fn single_order_projection_keeps_other_orders_until_full_reconciliation() {
        let (mut session, _dir) = fixture(true, false);
        for id in ["c-1", "c-2"] {
            session.assembly.state.append(&order(id)).unwrap();
        }
        session.sync_order("c-1").unwrap();
        assert_eq!(session.ledgers["123"].orders().len(), 1);
        let mut ended = order("c-1");
        ended.status = RecoveryStatus::Canceled;
        ended.details.as_mut().unwrap().order_status = OrderEventStatus::Canceled;
        session.assembly.state.append(&ended).unwrap();
        session.sync_order("c-1").unwrap();
        assert_eq!(
            session.ledgers["123"].orders()["c-1"].status,
            OrderEventStatus::Canceled
        );
        assert_eq!(session.assembly.state.active_records().count(), 1);
        assert_eq!(session.assembly.state.permission_records().count(), 1);
        assert_eq!(session.assembly.state.account_records().count(), 2);
        session.sync_orders(&[]).unwrap();
        assert_eq!(session.ledgers["123"].orders().len(), 2);
    }

    #[test]
    fn unresolved_recovery_window_survives_refresh_and_restart() {
        use super::super::{account::Account, account_stream::WalletEvent};
        let (mut session, dir, submitted, _) = capture_fixture();
        session
            .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
            .unwrap();
        let expected = session.account.matches_after_ms(&session.assembly.state);
        assert_eq!(expected, None);
        session
            .assembly
            .state
            .save_account_baseline(&session.account)
            .unwrap();
        let mut restored = Account::default();
        restored.restore_baseline(&session.assembly.state).unwrap();
        assert_eq!(restored.matches_after_ms(&session.assembly.state), expected);
        assert!(!restored.ready);
        assert!(dir.path().join("predict-account-baseline.json").exists());
    }

    #[test]
    fn journal_failure_publishes_no_fill_and_keeps_account_projection_frozen() {
        use super::super::account_stream::WalletEvent;
        let (mut session, dir, submitted, _) = capture_fixture();
        let journal = dir.path().join("execution-recovery.jsonl");
        std::fs::remove_file(&journal).unwrap();
        std::fs::create_dir(&journal).unwrap();
        assert!(
            session
                .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
                .is_err()
        );
        assert!(session.account.projection_invalid);
        assert!(session.account.positions.is_empty());
        assert_eq!(
            session.assembly.state.records()["c-1"]
                .details
                .as_ref()
                .unwrap()
                .filled_wei,
            "0"
        );
        assert!(!session.ready(pm_market_data::time::now_ns()));
        assert!(
            session
                .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
                .is_err()
        );
    }

    #[tokio::test]
    async fn slow_recovery_does_not_block_fills_and_transient_error_keeps_poll_alive() {
        use super::super::{account_stream::WalletEvent, recovery::Retryable};
        let (mut session, _dir, submitted, _) = capture_fixture();
        session.recovery_task = Some(tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Err(Retryable { retry_after: None }.into())
        }));
        tokio::time::timeout(Duration::from_millis(50), session.poll())
            .await
            .unwrap()
            .unwrap();
        session
            .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
            .unwrap();
        let positions = session.account.positions.clone();
        tokio::time::timeout(Duration::from_secs(1), session.wait_for_activity())
            .await
            .expect("对账完成应主动唤醒主循环");
        assert!(session.ready_recovery.is_some());
        session.poll().await.unwrap();
        assert_eq!(session.account.positions, positions);
        assert!(session.account.ready);
        assert!(!session.retry.due());
        assert!(session.recovery_task.is_none());
    }

    #[test]
    fn restart_rebuilds_provisional_and_journaled_confirmation_from_account_baseline() {
        use super::super::{
            account::{Account, integer},
            account_stream::WalletEvent,
            settlement::reduce,
        };
        for confirmed_before_crash in [false, true] {
            let (mut session, dir, submitted, success) = capture_fixture();
            session
                .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
                .unwrap();
            if confirmed_before_crash {
                let fill = WalletEvent::parse(success.clone())
                    .unwrap()
                    .execution()
                    .unwrap()
                    .unwrap();
                let record = &session.assembly.state.records()["c-1"];
                let (next, _) = reduce(record, &fill, pm_market_data::time::now_ns())
                    .unwrap()
                    .unwrap();
                // 模拟 journal 已落盘而账户投影前崩溃。
                session.assembly.state.append(&next).unwrap();
            }
            let config: crate::config::RuntimeConfig = serde_json::from_value(json!({
                "venue":"predict","modelKind":"har_fhs","dataConfig":"unused","rvArtifact":"unused","pricingArtifact":"unused",
                "predictExecution":session.config
            })).unwrap();
            drop(session);
            let mut assembly = assemble(&config, &Secrets(false)).unwrap().unwrap();
            assert_eq!(assembly.state.permission_records().count(), 1);
            let mut restored = Account::default();
            restored.restore_baseline(&assembly.state).unwrap();
            assert_eq!(
                restored.positions["123"],
                integer("1298972972972972973").unwrap()
            );
            assert_eq!(
                restored.collateral,
                integer(if confirmed_before_crash {
                    "3749400000000000000"
                } else {
                    "5000000000000000000"
                })
                .unwrap()
            );
            assert!(!restored.ready);
            assert!((restored.free_collateral - 3.7494).abs() < 1e-10);
            assembly.state.save_account_baseline(&restored).unwrap();
            let mut again = Account::default();
            again.restore_baseline(&assembly.state).unwrap();
            assert_eq!(restored.positions, again.positions);
            assert_eq!(restored.collateral, again.collateral);
            assert!(dir.path().join("predict-account-baseline.json").exists());
        }
    }

    #[test]
    fn sell_submitted_reserves_shares_and_only_confirmed_proceeds_become_cash() {
        use super::super::{account::integer, account_stream::WalletEvent};
        for maker in [false, true] {
            let (mut session, _dir, mut submitted, mut success) = capture_fixture();
            let mut record = session.assembly.state.records()["c-1"].clone();
            let d = record.details.as_mut().unwrap();
            d.intent.side = OrderSide::Sell;
            d.maker_amount = "1300000000000000000".into();
            d.taker_amount = "1250600000000000000".into();
            session.assembly.state.append(&record).unwrap();
            session
                .account
                .positions
                .insert("123".into(), integer("2000000000000000000").unwrap());
            for raw in [&mut submitted, &mut success] {
                raw["details"]["quoteType"] = "ASK".into();
                raw["isMaker"] = maker.into();
            }
            success["fee"] =
                json!({"type":"COLLATERAL","amountWei":if maker {"0"} else {"988000000000000"}});
            session
                .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
                .unwrap();
            assert_eq!(
                session.account.positions["123"],
                integer("700000000000000000").unwrap()
            );
            assert_eq!(session.account.free_collateral, 5.0);
            session
                .apply_execution_event(&WalletEvent::parse(success).unwrap())
                .unwrap();
            assert_eq!(
                session.account.positions["123"],
                integer("700000000000000000").unwrap()
            );
            assert_eq!(
                session.account.collateral,
                integer(if maker {
                    "6250600000000000000"
                } else {
                    "6249612000000000000"
                })
                .unwrap()
            );
        }
    }

    #[test]
    fn restored_round_trip_does_not_depend_on_client_id_sort_order() {
        use super::super::{
            account::{Account, integer},
            account_stream::WalletEvent,
            fills::{FeeAsset, FillFee},
            settlement::{Entry, Fact, Phase},
        };
        let (mut session, _dir, submitted, success) = capture_fixture();
        session
            .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
            .unwrap();
        session
            .apply_execution_event(&WalletEvent::parse(success).unwrap())
            .unwrap();
        let mut sell = order("c-0");
        let d = sell.details.as_mut().unwrap();
        d.intent.side = OrderSide::Sell;
        d.intent.quantity = 1.1;
        d.maker_amount = "1100000000000000000".into();
        d.taker_amount = "990000000000000000".into();
        d.filled_wei = d.maker_amount.clone();
        d.net_filled_wei = d.maker_amount.clone();
        d.order_status = OrderEventStatus::Filled;
        sell.status = RecoveryStatus::Filled;
        d.applied_settlement_ids = vec!["sell".into()];
        d.settlements.insert(
            "sell".into(),
            Entry {
                evidence: Default::default(),
                revision: 0,
                economic_at_ns: None,
                confirmed_at_ns: None,
                phase: Phase::Confirmed,
                fact: Some(Fact {
                    gross: integer("1100000000000000000").unwrap(),
                    price: integer("900000000000000000").unwrap(),
                    value: integer("990000000000000000").unwrap(),
                    is_maker: false,
                }),
                net: integer("1100000000000000000").unwrap(),
                estimated_fee: None,
                actual_fee: Some(FillFee {
                    amount: integer("2200000000000000").unwrap(),
                    asset: FeeAsset::Collateral,
                }),
            },
        );
        session.assembly.state.append(&sell).unwrap();
        let mut restored = Account::default();
        restored.restore_baseline(&session.assembly.state).unwrap();
        assert_eq!(
            restored.positions["123"],
            integer("198972972972972973").unwrap()
        );
        assert_eq!(restored.collateral, integer("4737200000000000000").unwrap());
    }

    #[test]
    fn session_fee_corrections_and_failed_settlement_keep_all_projections_consistent() {
        use super::super::{
            account::{integer, net_filled, units},
            account_stream::WalletEvent,
        };
        for delta in [-1_000_000i64, 1_000_000] {
            let (mut session, _dir, submitted, mut success) = capture_fixture();
            session
                .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
                .unwrap();
            success["fee"]["amountWei"] = (1_027_027_027_027_027i64 + delta).to_string().into();
            let update = session
                .apply_execution_event(&WalletEvent::parse(success).unwrap())
                .unwrap()
                .unwrap();
            assert!(update.fill_correction.is_some());
            let expected = integer("1300000000000000000").unwrap()
                - U256::from((1_027_027_027_027_027i64 + delta) as u64);
            assert_eq!(session.account.positions["123"], expected);
            session.sync_orders(&[]).unwrap();
            assert_eq!(
                session.ledgers["123"].orders()["c-1"].filled,
                units(expected).unwrap()
            );
            assert_eq!(
                session.ledgers["123"].snapshot(1).yes_position_qty,
                units(expected).unwrap()
            );
            assert_eq!(
                net_filled(
                    session.assembly.state.records()["c-1"]
                        .details
                        .as_ref()
                        .unwrap()
                )
                .unwrap(),
                expected
            );
            assert!(
                session
                    .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
                    .unwrap()
                    .is_none()
            );
        }
        let (mut session, _dir, mut submitted, _) = capture_fixture();
        session
            .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
            .unwrap();
        submitted["type"] = "orderTransactionFailed".into();
        let failed = WalletEvent::parse(submitted.clone()).unwrap();
        let update = session.apply_execution_event(&failed).unwrap().unwrap();
        assert_eq!(update.filled_quantity, 0.);
        assert_eq!(session.account.positions["123"], U256::ZERO);
        assert_eq!(
            session.account.collateral,
            integer("5000000000000000000").unwrap()
        );
        assert_eq!(session.account.free_collateral, 3.7494);
        assert!(session.ready(pm_market_data::time::now_ns()));
        assert!(
            !session.assembly.state.records()["c-1"]
                .details
                .as_ref()
                .unwrap()
                .needs_verification(session.assembly.state.session_id)
        );
        assert!(session.apply_execution_event(&failed).unwrap().is_none());
        submitted["type"] = "orderTransactionSubmitted".into();
        assert!(
            session
                .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn interleaved_partial_fills_use_each_price_and_reserve_without_reusing_cash() {
        use super::super::{
            account::{integer, units},
            account_stream::WalletEvent,
        };
        let (mut session, _dir, first, mut first_success) = capture_fixture();
        let mut record = session.assembly.state.records()["c-1"].clone();
        let d = record.details.as_mut().unwrap();
        d.intent.quantity = 2.0;
        d.taker_amount = "2000000000000000000".into();
        d.maker_amount = "1600000000000000000".into();
        session.assembly.state.append(&record).unwrap();
        session
            .account
            .recompute_available(&session.assembly.state)
            .unwrap();
        let mut second = first.clone();
        second["settlementId"] = "partial-2".into();
        second["fill"] = json!({"executedSizeWei":"700000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"280000000000000000"});
        session
            .apply_execution_event(&WalletEvent::parse(first.clone()).unwrap())
            .unwrap();
        session
            .apply_execution_event(&WalletEvent::parse(second.clone()).unwrap())
            .unwrap();
        assert_eq!(
            session.account.collateral,
            integer("5000000000000000000").unwrap()
        );
        assert!((session.account.free_collateral - 3.4694).abs() < 1e-10);
        second["type"] = "orderTransactionSuccess".into();
        second["fee"] = json!({"amountWei":"14000000000000000","type":"SHARES"});
        session
            .apply_execution_event(&WalletEvent::parse(second).unwrap())
            .unwrap();
        session
            .apply_execution_event(&WalletEvent::parse(first_success.clone()).unwrap())
            .unwrap();
        let d = session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap();
        assert_eq!(d.filled_wei, "2000000000000000000");
        assert_eq!(d.order_status, OrderEventStatus::Filled);
        let expected = integer("1984972972972972973").unwrap();
        assert_eq!(session.account.positions["123"], expected);
        assert_eq!(
            session.ledgers["123"].orders()["c-1"].filled,
            units(expected).unwrap()
        );
        assert_eq!(session.account.confirmed_fills.len(), 2);
        assert!((session.account.free_collateral - 3.4694).abs() < 1e-10);
        let mut other = order("c-2");
        other.details.as_mut().unwrap().filled_wei = "0".into();
        session.assembly.state.append(&other).unwrap();
        assert!(
            session
                .account
                .recompute_available(&session.assembly.state)
                .is_err()
        );
        first_success["orderHash"] = format!("0x{}", "ff".repeat(32)).into();
        assert!(
            session
                .apply_execution_event(&WalletEvent::parse(first_success).unwrap())
                .unwrap()
                .is_none()
        );
        assert!(!session.account.ready);
    }

    #[tokio::test]
    async fn rest_recovers_provisional_confirmation_without_double_counting_or_overwriting_index_lag()
     {
        use super::super::{account::integer, account_stream::WalletEvent, settlement::Phase};
        use axum::{
            Json, Router,
            extract::State,
            routing::{get, post},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        for mode in 0..3 {
            let receive_submitted = mode == 0;
            let (mut session, _dir, submitted, success) = capture_fixture();
            if mode == 2 {
                let mut previous = session.assembly.state.records()["c-1"].clone();
                previous.client_order_id = "previous".into();
                previous.order_hash = Some(format!("0x{}", "cd".repeat(32)));
                previous.details.as_mut().unwrap().order_id = Some("previous".into());
                previous.details.as_mut().unwrap().token_id = "124".into();
                session.assembly.state.append(&previous).unwrap();
                let mut prior_success = success.clone();
                prior_success["orderHash"] = previous.order_hash.unwrap().into();
                prior_success["orderId"] = "previous".into();
                session
                    .apply_execution_event(&WalletEvent::parse(prior_success).unwrap())
                    .unwrap();
                session.account.collateral = integer("5000000000000000000").unwrap();
            }
            if receive_submitted {
                session
                    .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
                    .unwrap();
            }
            let wallet = session.wallet.trading_account().to_string();
            let phase = Arc::new(AtomicUsize::new(0));
            let remote = json!({"id":submitted["orderId"],"marketId":123,"amount":"1300000000000000000","amountFilled":"1300000000000000000","status":"FILLED",
            "order":{"hash":submitted["orderHash"],"maker":wallet,"signer":wallet,"tokenId":"123","side":0,"makerAmount":"1250600000000000000","takerAmount":"1300000000000000000"}});
            let matched = json!({"settlementId":submitted["settlementId"],"transactionHash":format!("0x{}","ee".repeat(32)),"priceExecuted":"962000000000000000",
            "taker":{"hash":submitted["orderHash"],"quoteType":"Bid","amount":"1300000000000000000","fee":{"amount":"1027027027027027","type":"SHARES"}},"makers":[]});
            let app = Router::new()
            .route("/v1/account", get(move || { let w=wallet.clone(); async move { Json(json!({"success":true,"data":{"address":w}})) } }))
            .route("/v1/orders", get(|| async { Json(json!({"success":true,"data":[]})) }))
            .route("/v1/orders/{hash}", get(move |axum::extract::Path(hash):axum::extract::Path<String>| {let mut r=remote.clone(); async move { if hash == format!("0x{}", "cd".repeat(32)) { r["id"]="previous".into(); r["order"]["hash"]=hash.into(); r["order"]["tokenId"]="124".into(); } Json(json!({"success":true,"data":r}))}}))
            .route("/v1/positions", get(move |State(p):State<Arc<AtomicUsize>>| async move {
                let mut rows=if p.load(Ordering::SeqCst)>=2 {vec![json!({"id":"p-1","outcome":{"onChainId":"123"},"amount":"1298972972972972973"})]} else {vec![]};
                if mode == 2 { rows.push(json!({"id":"prior", "outcome":{"onChainId":"124"},"amount":"1298972972972972973"})); }
                Json(json!({"success":true,"data":rows}))
            }))
            .route("/v1/orders/matches", get(move |State(p):State<Arc<AtomicUsize>>| {let m=matched.clone(); async move {
                Json(json!({"success":true,"data":if p.load(Ordering::SeqCst)>=1 {vec![m]} else {vec![]}}))
            }}))
            .route("/rpc",post(|Json(v):Json<serde_json::Value>| async move {
                let result=match v["method"].as_str().unwrap() {
                    "eth_chainId"=>json!("0x38"),"eth_blockNumber"=>json!("0x11"),
                    "eth_getTransactionReceipt"=>json!({"transactionHash":v["params"][0],"status":"0x1","blockNumber":"0x10"}),
                    "eth_call"=>json!(format!("0x{:064x}",integer("3749400000000000000").unwrap())),
                    _=>panic!("recovery must not broadcast"),
                }; Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
            })).with_state(phase.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            session.rest = PredictRest::mock(base.clone());
            session.rpc = PredictRpc::mock(format!("{base}/rpc"), 56);
            let first = session.refresh().await.unwrap();
            assert!(first.iter().all(|u| u.fill_correction.is_none()
                && (u.filled_quantity == 0.0 || !u.reason.is_empty())));
            if receive_submitted {
                assert_eq!(
                    session.account.positions["123"],
                    integer("1298972972972972973").unwrap()
                );
            } else {
                assert!(!session.account.positions.contains_key("123"));
            }
            assert!(session.account.ready);
            // 模拟多次空页、健康时间跨过 60 秒后重启，恢复起点仍钉在订单创建时刻。
            for _ in 0..2 {
                let data = super::super::recovery::ReadRequest::new(
                    &session.account,
                    &session.assembly.state,
                )
                .unwrap()
                .read(
                    session.rest.clone(),
                    session.rpc.clone(),
                    session.wallet.trading_account(),
                )
                .await
                .unwrap();
                let later = pm_market_data::time::now_ns() + 120_000_000_000;
                session
                    .account
                    .apply_refresh(
                        data,
                        session.wallet.trading_account(),
                        &mut session.assembly.state,
                        later,
                    )
                    .unwrap();
                session
                    .assembly
                    .state
                    .save_account_baseline(&session.account)
                    .unwrap();
            }
            let mut restarted = Account::default();
            restarted.restore_baseline(&session.assembly.state).unwrap();
            assert_eq!(restarted.matches_after_ms(&session.assembly.state), Some(0));
            session.account = restarted;
            phase.store(1, Ordering::SeqCst);
            let updates = session.refresh().await.unwrap();
            if !receive_submitted {
                assert!(updates.iter().all(|u| u.fill_correction.is_none()));
                assert!(
                    session
                        .account
                        .positions
                        .get("123")
                        .is_none_or(|p| p.is_zero())
                );
                assert!(
                    session.assembly.state.records()["c-1"]
                        .details
                        .as_ref()
                        .unwrap()
                        .needs_verification(session.assembly.state.session_id)
                );
                server.abort();
                continue;
            }
            assert_eq!(updates.len(), 1);
            assert!(updates[0].fill_correction.is_some());
            assert_eq!(
                session.assembly.state.records()["c-1"]
                    .details
                    .as_ref()
                    .unwrap()
                    .settlements
                    .values()
                    .next()
                    .unwrap()
                    .phase,
                Phase::Confirmed
            );
            assert_eq!(
                session.account.positions["123"],
                integer("1298972972972972973").unwrap()
            );
            assert!(!session.account.ready);
            phase.store(2, Ordering::SeqCst);
            assert!(session.refresh().await.unwrap().is_empty());
            assert!(session.account.ready);
            assert_eq!(
                session.account.collateral,
                integer("3749400000000000000").unwrap()
            );
            assert!(
                session
                    .apply_execution_event(&WalletEvent::parse(success).unwrap())
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                session.ledgers["123"].snapshot(1).yes_position_qty,
                1.298972972972973
            );
            server.abort();
        }
    }

    #[tokio::test]
    async fn restored_orders_use_shared_gtc_policy_and_dry_run_never_cancels() {
        for account_mode in [false, true] {
            for maker in [false, true] {
                let (mut session, _dir) = fixture_mode(maker, true, account_mode);
                session.assembly.state.append(&order("c-1")).unwrap();
                session.sync_orders(&[]).unwrap();
                let ledger = &session.ledgers["123"];
                assert_eq!(ledger.orders()["c-1"].filled, 3.);
                assert_eq!(ledger.due_cancels(3).is_empty(), maker);
                let replay = session.replay("123").unwrap();
                assert_eq!(replay[0].1.filled_quantity, 3.);
                assert!(session.cancel("c-1").await.unwrap().is_none());
                assert!(
                    !session.assembly.state.records()["c-1"]
                        .details
                        .as_ref()
                        .unwrap()
                        .pending_cancel
                );
                assert!(session.cancel_all().await.unwrap().is_empty());
            }
        }
    }

    #[test]
    fn captured_submitted_updates_positions_without_rest_and_success_only_finalizes() {
        use super::super::{
            account::{integer, net_filled},
            account_stream::WalletEvent,
            settlement::Phase,
        };
        let submitted: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/predict-submitted.json"
        ))
        .unwrap();
        let success: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/predict-success.json"))
                .unwrap();
        for reverse in [false, true] {
            let (mut session, _dir) = fixture(true, false);
            let mut record = order("c-1");
            record.order_hash = Some(submitted["orderHash"].as_str().unwrap().into());
            let d = record.details.as_mut().unwrap();
            d.order_id = Some(submitted["orderId"].as_str().unwrap().into());
            d.intent.quantity = 1.3;
            d.intent.limit_price = Some(0.962);
            d.taker_amount = "1300000000000000000".into();
            d.maker_amount = "1250600000000000000".into();
            d.filled_wei = "0".into();
            d.net_filled_wei = "0".into();
            d.order_status = OrderEventStatus::Accepted;
            session.assembly.state.append(&record).unwrap();
            session.account.collateral = integer("5000000000000000000").unwrap();
            session.account.ready = true;
            session.account.updated_at_ns = pm_market_data::time::now_ns();
            session
                .account
                .recompute_available(&session.assembly.state)
                .unwrap();
            assert!((session.account.free_collateral - 3.7494).abs() < 1e-10);
            let first = if reverse { &success } else { &submitted };
            let update = session
                .apply_execution_event(&WalletEvent::parse(first.clone()).unwrap())
                .unwrap()
                .unwrap();
            assert_eq!(update.status, OrderEventStatus::Filled);
            assert_eq!(
                session.account.positions["123"],
                integer("1298972972972972973").unwrap()
            );
            assert!(session.ready(pm_market_data::time::now_ns()));
            if !reverse {
                let update = session
                    .apply_execution_event(&WalletEvent::parse(success.clone()).unwrap())
                    .unwrap()
                    .unwrap();
                assert!(update.fill_correction.is_some());
            }
            for raw in [&submitted, &success, &submitted, &success] {
                assert!(
                    session
                        .apply_execution_event(&WalletEvent::parse(raw.clone()).unwrap())
                        .unwrap()
                        .is_none()
                );
            }
            let record = &session.assembly.state.records()["c-1"];
            let d = record.details.as_ref().unwrap();
            assert_eq!(net_filled(d).unwrap(), session.account.positions["123"]);
            assert_eq!(
                session.ledgers["123"].orders()["c-1"].filled,
                update.filled_quantity
            );
            assert_eq!(
                d.settlements.values().next().unwrap().phase,
                Phase::Confirmed
            );
            assert_eq!(
                session.account.collateral,
                integer("3749400000000000000").unwrap()
            );
            assert_eq!(session.account.confirmed_fills.len(), 1);
            // REST/RPC 指向不可用地址；该路径若新增任何请求即失败。
            assert!(session.replay("123").unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn normal_poll_uses_local_state_without_private_balance_requests() {
        let (mut session, _dir) = fixture(false, true);
        session.account.ready = true;
        session.account.updated_at_ns = pm_market_data::time::now_ns();
        session.last_refresh = Instant::now();
        assert!(session.poll().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn shutdown_attempts_every_order_and_preserves_unconfirmed_cancels() {
        for account_mode in [false, true] {
            let (mut session, _dir) = fixture_mode(false, false, account_mode);
            session.assembly.state.sync_on_terminal = true;
            let before = session.assembly.state.journal_syncs;
            for id in ["c-1", "c-2"] {
                session.assembly.state.append(&order(id)).unwrap();
            }
            session.sync_orders(&[]).unwrap();
            assert!(session.cancel_all().await.is_err());
            assert_eq!(session.assembly.state.journal_syncs, before + 1);
            for record in session.assembly.state.records().values() {
                assert!(!terminal(record.status));
                assert!(record.details.as_ref().unwrap().pending_cancel);
            }
            assert!(!session.ready(pm_market_data::time::now_ns()));
        }
    }

    #[tokio::test]
    async fn account_never_uses_eoa_automatic_approval() {
        let (mut session, _dir) = fixture_mode(false, false, true);
        session.config.allow_approval_transactions = true;
        let steps = chain::approvals(56, true, true, OrderSide::Buy).unwrap();
        let error = session
            .wallet
            .check_approvals(
                &session.rpc,
                &steps,
                U256::from(1),
                &session.config,
                &mut session.assembly.state,
            )
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Account automatic approval unsupported")
        );
        assert!(session.assembly.state.transactions().is_empty());
    }

    #[tokio::test]
    async fn expired_private_session_reauthenticates_once_and_only_retries_reads() {
        use axum::{
            Json, Router,
            http::{HeaderMap, StatusCode},
            routing::{get, post},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let auths = Arc::new(AtomicUsize::new(0));
        let count = auths.clone();
        let app=Router::new()
            .route("/v1/account",get(|headers:HeaderMap|async move {
                if headers.get("authorization").and_then(|h|h.to_str().ok())!=Some("Bearer fixture-jwt") {
                    return (StatusCode::UNAUTHORIZED,Json(json!({"success":false})));
                }
                (StatusCode::OK,Json(json!({"success":true,"data":{"address":"0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf"}})))
            }))
            .route("/v1/auth/message",get(||async{Json(json!({"success":true,"data":{"message":"Please sign this message to log in. fixture"}}))}))
            .route("/v1/auth",post(move |Json(v):Json<serde_json::Value>|{let count=count.clone();async move {
                assert!(v["data"].is_null());assert_eq!(v["signer"],"0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf");
                count.fetch_add(1,Ordering::SeqCst);Json(json!({"success":true,"data":{"token":"fixture-jwt"}}))
            }}))
            .route("/v1/orders",get(||async{Json(json!({"success":true,"data":[]}))}))
            .route("/v1/positions",get(||async{Json(json!({"success":true,"data":[]}))}))
            .route("/v1/orders/matches",get(||async{Json(json!({"success":true,"data":[]}))}))
            .route("/rpc",post(|Json(v):Json<serde_json::Value>|async move {
                let result=match v["method"].as_str().unwrap(){"eth_chainId"=>json!("0x38"),"eth_call"=>json!(format!("0x{:064x}",U256::from(1))),_=>panic!("unexpected RPC")};
                Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (mut session, _dir) = fixture(false, true);
        session.rest = PredictRest::mock(base.clone());
        session.rpc = PredictRpc::mock(format!("{base}/rpc"), 56);
        session.refresh().await.unwrap();
        session.refresh().await.unwrap();
        assert_eq!(auths.load(Ordering::SeqCst), 1);
        assert!(session.ready(pm_market_data::time::now_ns()));
        server.abort();
    }

    #[test]
    fn verified_failure_reverses_confirmed_cash_and_restarts_without_double_effect() {
        use super::super::{
            account_stream::WalletEvent,
            settlement::{Phase, Source},
        };
        let (mut session, _dir, submitted, success) = capture_fixture();
        session
            .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
            .unwrap();
        session
            .apply_execution_event(&WalletEvent::parse(success.clone()).unwrap())
            .unwrap();
        // 旧 journal 的 Stream 确认尚未获得逐笔终态证据，仍允许 REST 后续核实。
        let mut before = session.assembly.state.records()["c-1"].clone();
        for entry in before.details.as_mut().unwrap().settlements.values_mut() {
            entry.evidence.source = Source::Stream;
            entry.evidence.verified = None;
            entry.evidence.reported_terminal = None;
        }
        session.assembly.state.append(&before).unwrap();
        let mut evidence = WalletEvent::parse(success)
            .unwrap()
            .execution()
            .unwrap()
            .unwrap();
        evidence.source = Source::Venue;
        evidence.phase = Phase::Failed;
        evidence.fee = None;
        let (next, update) =
            super::super::settlement::reduce(&before, &evidence, pm_market_data::time::now_ns())
                .unwrap()
                .unwrap();
        let mut candidate = session.account.clone();
        candidate
            .apply_transition(&before, &next, &evidence.settlement_id)
            .unwrap();
        candidate
            .recompute_after(&session.assembly.state, Some(&next))
            .unwrap();
        assert_eq!(update.filled_quantity, 0.0);
        assert_eq!(
            candidate.positions.get("123").copied().unwrap_or_default(),
            U256::ZERO
        );
        assert_eq!(candidate.free_collateral, 3.7494);
        assert_eq!(next.status, RecoveryStatus::Accepted);
        session.assembly.state.append(&next).unwrap();
        session.account = candidate;
        let mut restored = Account::default();
        restored.restore_baseline(&session.assembly.state).unwrap();
        assert_eq!(
            restored.positions.get("123").copied().unwrap_or_default(),
            session
                .account
                .positions
                .get("123")
                .copied()
                .unwrap_or_default()
        );
        assert_eq!(restored.collateral, session.account.collateral);
        assert_eq!(restored.free_collateral, session.account.free_collateral);
        assert!(
            super::super::settlement::reduce(&next, &evidence, 9)
                .unwrap()
                .is_none()
        );
        evidence.phase = Phase::Confirmed;
        assert!(super::super::settlement::reduce(&next, &evidence, 9).is_err());
    }

    #[test]
    fn dependent_sale_prevents_partial_buy_reversal() {
        use super::super::{
            account_stream::WalletEvent,
            settlement::{Phase, Source},
        };
        let (mut session, _dir, submitted, success) = capture_fixture();
        session
            .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
            .unwrap();
        session
            .apply_execution_event(&WalletEvent::parse(success.clone()).unwrap())
            .unwrap();
        let quantity = session.account.positions["123"];
        session
            .account
            .apply_local_fill("123", OrderSide::Sell, quantity)
            .unwrap();
        // 旧 journal 的 Stream 确认尚未获得逐笔终态证据，仍允许 REST 后续核实。
        let mut before = session.assembly.state.records()["c-1"].clone();
        for entry in before.details.as_mut().unwrap().settlements.values_mut() {
            entry.evidence.source = Source::Stream;
            entry.evidence.verified = None;
            entry.evidence.reported_terminal = None;
        }
        session.assembly.state.append(&before).unwrap();
        let mut evidence = WalletEvent::parse(success)
            .unwrap()
            .execution()
            .unwrap()
            .unwrap();
        evidence.source = Source::Venue;
        evidence.phase = Phase::Failed;
        evidence.fee = None;
        let (next, _) =
            super::super::settlement::reduce(&before, &evidence, pm_market_data::time::now_ns())
                .unwrap()
                .unwrap();
        let cash = session.account.collateral;
        assert!(
            session
                .account
                .apply_transition(&before, &next, &evidence.settlement_id)
                .is_err()
        );
        assert_eq!(
            session
                .account
                .positions
                .get("123")
                .copied()
                .unwrap_or_default(),
            U256::ZERO
        );
        assert_eq!(session.account.collateral, cash);
        assert_eq!(session.assembly.state.records()["c-1"], before);
    }

    #[test]
    fn invalid_execution_is_isolated_and_independent_messages_continue() {
        use super::super::account_stream::{AccountStreamMessage, WalletEvent};
        for field in ["isMaker", "timestamp", "price"] {
            let (mut session, _dir, mut invalid, _) = capture_fixture();
            if field == "price" {
                invalid["fill"]
                    .as_object_mut()
                    .unwrap()
                    .remove("executedPriceWei");
            } else {
                invalid.as_object_mut().unwrap().remove(field);
            }
            let mut other = session.assembly.state.records()["c-1"].clone();
            other.client_order_id = "independent".into();
            other.order_hash = Some(format!("0x{}", "cd".repeat(32)));
            let d = other.details.as_mut().unwrap();
            d.intent.market_id = "456".into();
            d.token_id = "456".into();
            d.order_id = Some("other".into());
            session.assembly.state.append(&other).unwrap();
            let mut valid: serde_json::Value = serde_json::from_str(include_str!(
                "../../../tests/fixtures/predict-submitted.json"
            ))
            .unwrap();
            valid["orderHash"] = other.order_hash.clone().unwrap().into();
            valid["orderId"] = "other".into();
            valid["settlementId"] = "independent".into();
            session.account_stream = Some(AccountStream::mock(vec![
                AccountStreamMessage::Event(WalletEvent::parse(invalid).unwrap()),
                AccountStreamMessage::Event(WalletEvent::parse(valid).unwrap()),
            ]));
            let updates = session.apply_stream_messages().unwrap();
            assert_eq!(updates.len(), 2);
            assert!(!updates[0].reason.is_empty());
            assert!(
                session
                    .account
                    .positions
                    .get("123")
                    .is_none_or(|p| *p == U256::ZERO)
            );
            assert!(session.account.positions["456"] > U256::ZERO);
            assert!(session.account.ready);
            let d = session.assembly.state.records()["c-1"]
                .details
                .as_ref()
                .unwrap();
            assert!(d.needs_verification(session.assembly.state.session_id));
        }
    }

    #[tokio::test]
    async fn finite_permissions_convert_reservation_to_consumption_and_do_not_regrant_on_retry() {
        use super::super::{account::integer, account_stream::WalletEvent};
        use axum::{Json, Router, routing::post};
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        };
        for account_mode in [false, true] {
            let (mut session, _dir, submitted, success) = capture_fixture_mode(account_mode);
            let capacity = Arc::new(Mutex::new(integer("2000000000000000000").unwrap()));
            let calls = Arc::new(AtomicUsize::new(0));
            let (c, n) = (capacity.clone(), calls.clone());
            let app = Router::new().route("/rpc", post(move |Json(v):Json<serde_json::Value>| {let(c,n)=(c.clone(),n.clone()); async move {
                assert_eq!(v["method"],"eth_call"); n.fetch_add(1,Ordering::SeqCst);
                Json(json!({"jsonrpc":"2.0","id":1,"result":format!("0x{:064x}", *c.lock().unwrap())}))
            }}));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            session.rpc =
                PredictRpc::mock(format!("http://{}/rpc", listener.local_addr().unwrap()), 56);
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let steps = chain::approvals(56, false, false, OrderSide::Buy).unwrap();
            let half = integer("500000000000000000").unwrap();
            let separate =
                WalletExecution::new(&session.config, &session.assembly.secrets).unwrap();
            separate
                .check_approvals(
                    &session.rpc,
                    &steps,
                    half,
                    &session.config,
                    &mut session.assembly.state,
                )
                .await
                .unwrap();
            *capacity.lock().unwrap() = integer("3000000000000000000").unwrap();
            separate
                .check_approvals(
                    &session.rpc,
                    &steps,
                    integer("1000000000000000000").unwrap(),
                    &session.config,
                    &mut session.assembly.state,
                )
                .await
                .unwrap();
            *capacity.lock().unwrap() = integer("2000000000000000000").unwrap();
            let prior_calls = calls.load(Ordering::SeqCst);
            session
                .wallet
                .check_approvals(
                    &session.rpc,
                    &steps,
                    half,
                    &session.config,
                    &mut session.assembly.state,
                )
                .await
                .unwrap();
            session
                .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
                .unwrap();
            session
                .wallet
                .check_approvals(
                    &session.rpc,
                    &steps,
                    half,
                    &session.config,
                    &mut session.assembly.state,
                )
                .await
                .unwrap();
            session
                .apply_execution_event(&WalletEvent::parse(success).unwrap())
                .unwrap();
            session
                .wallet
                .check_approvals(
                    &session.rpc,
                    &steps,
                    half,
                    &session.config,
                    &mut session.assembly.state,
                )
                .await
                .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), prior_calls + 1);
            let too_much = integer("800000000000000000").unwrap();
            for _ in 0..2 {
                assert!(
                    session
                        .wallet
                        .check_approvals(
                            &session.rpc,
                            &steps,
                            too_much,
                            &session.config,
                            &mut session.assembly.state
                        )
                        .await
                        .is_err()
                );
            }
            assert_eq!(calls.load(Ordering::SeqCst), prior_calls + 3);
            let mut other = steps.clone();
            other[0].spender = "0x2222222222222222222222222222222222222222"
                .parse()
                .unwrap();
            session
                .wallet
                .check_approvals(
                    &session.rpc,
                    &other,
                    half,
                    &session.config,
                    &mut session.assembly.state,
                )
                .await
                .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), prior_calls + 4);
            *capacity.lock().unwrap() = integer("749400000000000000").unwrap();
            let replacement =
                WalletExecution::new(&session.config, &session.assembly.secrets).unwrap();
            replacement
                .check_approvals(
                    &session.rpc,
                    &steps,
                    half,
                    &session.config,
                    &mut session.assembly.state,
                )
                .await
                .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), prior_calls + 5);
            session.wallet.invalidate_approvals().unwrap();
            session
                .wallet
                .check_approvals(
                    &session.rpc,
                    &steps,
                    half,
                    &session.config,
                    &mut session.assembly.state,
                )
                .await
                .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), prior_calls + 6);
            server.abort();
        }
    }

    #[tokio::test]
    async fn rest_orders_with_existing_approvals_do_not_require_bnb() {
        use axum::{
            Json, Router,
            http::StatusCode,
            routing::{get, post},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let posts = Arc::new(AtomicUsize::new(0));
        let count = posts.clone();
        let app = Router::new()
            .route("/v1/markets/123", get(|| async {
                Json(json!({"success":true,"data":{
                    "id":123,"tradingStatus":"OPEN","feeRateBps":200,
                    "isNegRisk":false,"isYieldBearing":false,"decimalPrecision":2,
                    "outcomes":[{"indexSet":1,"onChainId":"123"},{"indexSet":2,"onChainId":"456"}]
                }}))
            }))
            .route("/v1/orders", post(move || {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::BAD_REQUEST, Json(json!({"success":false,"code":400})))
                }
            }))
            .route("/rpc", post(|Json(v): Json<serde_json::Value>| async move {
                // 仅 allowance 查询有效；BNB、nonce 和广播请求都会使测试失败。
                assert_eq!(v["method"], "eth_call");
                Json(json!({"jsonrpc":"2.0","id":1,"result":format!("0x{:064x}", U256::from(10).pow(U256::from(20)))}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for dry_run in [true, false] {
            let (mut session, _dir) = fixture(false, dry_run);
            session.rest = PredictRest::mock(base.clone());
            session.rpc = PredictRpc::mock(format!("{base}/rpc"), 56);
            session.account.ready = true;
            session.account.updated_at_ns = pm_market_data::time::now_ns();
            session.account.collateral = U256::from(10).pow(U256::from(19));
            session.account.free_collateral = 10.;
            let now = pm_market_data::time::now_ns();
            let context = MarketContext {
                market_id: "123".into(),
                symbol: "btc".into(),
                yes_instrument_id: "yes".into(),
                no_instrument_id: "no".into(),
                start_ns: now - 1_000_000_000,
                expiry_ns: now + 300_000_000_000,
                strike: 100.,
                tick_size: Some(0.01),
                quantity_increment: Some(0.01),
                min_order_quantity: None,
            };
            let intent = order("c-1").details.unwrap().intent;
            let (_, update) = session.submit(&intent, &context).await.unwrap();
            assert_eq!(update.is_none(), dry_run);
            if let Some(update) = update {
                assert_eq!(update.status, OrderEventStatus::Rejected);
            }
        }
        assert_eq!(posts.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn both_modes_reauthenticate_and_keep_trading_account_balances_isolated() {
        use axum::{
            Json, Router,
            extract::Query,
            http::{HeaderMap, StatusCode},
            routing::{get, post},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        for account_mode in [false, true] {
            for funded in [false, true] {
                let (mut session, _dir) = fixture_mode(false, true, account_mode);
                let address = session.wallet.trading_account().to_checksum(None);
                let expected = address.clone();
                let message = "Please sign this message to log in. fixture";
                let proof = session.wallet.auth_proof(message).unwrap();
                let auths = Arc::new(AtomicUsize::new(0));
                let count = auths.clone();
                let query_address = address.clone();
                let rpc_address = address.to_lowercase();
                let app = Router::new()
                    .route("/v1/account", get(move |headers: HeaderMap| {
                        let address = address.clone();
                        async move {
                            if headers.get("authorization").and_then(|h| h.to_str().ok()) != Some("Bearer session-token") {
                                return (StatusCode::UNAUTHORIZED, Json(json!({"success":false})));
                            }
                            (StatusCode::OK, Json(json!({"success":true,"data":{"address":address}})))
                        }
                    }))
                    .route("/v1/auth/message", get(move || async move { Json(json!({"success":true,"data":{"message":message}})) }))
                    .route("/v1/auth", post(move |Json(body): Json<serde_json::Value>| {
                        let proof = proof.clone(); let count = count.clone();
                        async move { assert!(body == proof, "auth proof differs from selected wallet mode"); count.fetch_add(1, Ordering::SeqCst);
                            Json(json!({"success":true,"data":{"token":"session-token"}})) }
                    }))
                    .route("/v1/orders", get(|| async { Json(json!({"success":true,"data":[]})) }))
                    .route("/v1/positions", get(|| async { Json(json!({"success":true,"data":[{"id":"p","outcome":{"onChainId":"123"},"amount":"2000000000000000000"}]})) }))
                    .route("/v1/orders/matches", get(move |Query(query): Query<BTreeMap<String,String>>| {
                        let address = query_address.clone(); async move {
                            assert!(query.values().any(|v| v.eq_ignore_ascii_case(&address)), "matches must use trading account");
                            Json(json!({"success":true,"data":[]}))
                        }
                    }))
                    .route("/rpc", post(move |Json(v): Json<serde_json::Value>| {
                        let address = rpc_address.clone(); async move {
                            let result = match v["method"].as_str().unwrap() {
                                "eth_chainId" => json!("0x38"),
                                "eth_call" => {
                                    let data = v["params"][0]["data"].as_str().unwrap().to_lowercase();
                                    assert!(data.ends_with(address.trim_start_matches("0x")), "balance queried wrong account");
                                    json!(format!("0x{:064x}", if funded { U256::from(5)*U256::from(10).pow(U256::from(18)) } else { U256::ZERO }))
                                }
                                _ => panic!("read-only refresh attempted unexpected RPC"),
                            };
                            Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
                        }
                    }));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let base = format!("http://{}", listener.local_addr().unwrap());
                let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                session.rest = PredictRest::mock(base.clone());
                session.rpc = PredictRpc::mock(format!("{base}/rpc"), 56);
                session.refresh().await.unwrap();
                session.refresh().await.unwrap();
                assert_eq!(auths.load(Ordering::SeqCst), 1);
                assert_eq!(
                    session.account.free_collateral,
                    if funded { 5. } else { 0. }
                );
                assert_eq!(
                    session.account.positions["123"],
                    U256::from(2) * U256::from(10).pow(U256::from(18))
                );
                // 401 后的主体不匹配必须阻断，不能使用 owner 身份继续。
                let wrong = Router::new().route("/v1/account", get(|| async {
                    Json(json!({"success":true,"data":{"address":"0x2222222222222222222222222222222222222222"}}))
                }));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                session.rest =
                    PredictRest::mock(format!("http://{}", listener.local_addr().unwrap()));
                let wrong_server =
                    tokio::spawn(async move { axum::serve(listener, wrong).await.unwrap() });
                assert!(session.refresh().await.is_err());
                assert!(!session.account.ready);
                assert_eq!(session.wallet.trading_account().to_checksum(None), expected);
                wrong_server.abort();
                server.abort();
            }
        }
    }

    #[tokio::test]
    async fn both_modes_submit_same_intent_with_isolated_signature_and_approval_owner() {
        use axum::{
            Json, Router,
            http::StatusCode,
            routing::{get, post},
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        for account_mode in [false, true] {
            for (side, status, dry_run, approval) in [
                (OrderSide::Buy, 201, false, true),
                (OrderSide::Sell, 201, false, true),
                (OrderSide::Buy, 400, false, true),
                (OrderSide::Sell, 503, false, true),
                (OrderSide::Buy, 201, true, true),
                (OrderSide::Buy, 201, false, false),
            ] {
                let (mut session, dir) = fixture_mode(false, dry_run, account_mode);
                let owner = session.wallet.trading_account().to_string().to_lowercase();
                let expected_owner = owner.clone();
                let posts = Arc::new(AtomicUsize::new(0));
                let count = posts.clone();
                let app = Router::new()
                    .route("/v1/markets/123",get(|| async {Json(json!({"success":true,"data":{
                        "id":123,"tradingStatus":"OPEN","feeRateBps":200,"isNegRisk":true,"isYieldBearing":true,"decimalPrecision":2,
                        "outcomes":[{"indexSet":1,"onChainId":"123"},{"indexSet":2,"onChainId":"456"}]
                    }}))}))
                    .route("/v1/orders",post(move |Json(body):Json<serde_json::Value>| {
                        let count=count.clone(); let owner=owner.clone(); async move {
                            count.fetch_add(1,Ordering::SeqCst);
                            let order=&body["data"]["order"];
                            assert_eq!(order["maker"].as_str().unwrap().to_lowercase(),owner);
                            assert_eq!(order["signer"],order["maker"]);
                            assert_eq!(order["tokenId"],"123");
                            assert_eq!(order["makerAmount"],if side==OrderSide::Buy {"4000000000000000000"}else{"10000000000000000000"});
                            let sig=order["signature"].as_str().unwrap();
                            assert_eq!(sig.len(),if account_mode {174}else{132});
                            (StatusCode::from_u16(status).unwrap(),Json(if status==201 {
                                json!({"success":true,"data":{"code":"OK","orderId":"1234","orderHash":order["hash"]}})
                            }else{json!({"success":false,"code":status,"error":"create_order_fill_or_kill_not_supported","message":"secret echoed"})}))
                        }
                    }))
                    .route("/rpc",post(move |Json(v):Json<serde_json::Value>| {
                        let owner=expected_owner.clone(); async move {
                            assert_eq!(v["method"],"eth_call", "existing Account permissions must not query gas or broadcast");
                            let data=v["params"][0]["data"].as_str().unwrap().to_lowercase();
                            assert!(data[10..74].ends_with(owner.trim_start_matches("0x")),"approval owner is wrong");
                            let value = if !approval {U256::ZERO} else if data.starts_with("0xe985e9c5") {U256::from(1)} else {U256::MAX};
                            Json(json!({"jsonrpc":"2.0","id":1,"result":format!("0x{:064x}",value)}))
                        }
                    }));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let base = format!("http://{}", listener.local_addr().unwrap());
                let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                session.rest = PredictRest::mock(base.clone());
                session.rpc = PredictRpc::mock(format!("{base}/rpc"), 56);
                session.account.ready = true;
                session.account.updated_at_ns = pm_market_data::time::now_ns();
                session.account.collateral = U256::from(10).pow(U256::from(20));
                session.account.free_collateral = 100.;
                session
                    .account
                    .positions
                    .insert("123".into(), U256::from(10).pow(U256::from(20)));
                let now = pm_market_data::time::now_ns();
                let context = MarketContext {
                    market_id: "123".into(),
                    symbol: "btc".into(),
                    yes_instrument_id: "yes".into(),
                    no_instrument_id: "no".into(),
                    start_ns: now - 1_000_000_000,
                    expiry_ns: now + 300_000_000_000,
                    strike: 100.,
                    tick_size: Some(0.01),
                    quantity_increment: Some(0.01),
                    min_order_quantity: None,
                };
                let mut intent = order("c-1").details.unwrap().intent;
                intent.side = side;
                let result = session.submit(&intent, &context).await;
                assert_eq!(result.is_ok(), approval);
                assert_eq!(
                    posts.load(Ordering::SeqCst),
                    usize::from(approval && !dry_run)
                );
                if approval && !dry_run {
                    let (id, update) = result.unwrap();
                    let record = &session.assembly.state.records()[&id];
                    assert_eq!(record.details.as_ref().unwrap().fee_rate_bps, Some(200));
                    assert_eq!(
                        session.account.positions["123"],
                        U256::from(10).pow(U256::from(20))
                    );
                    if status == 201 {
                        assert!(session.ready(pm_market_data::time::now_ns()));
                        assert_eq!(
                            session.account.free_collateral,
                            if side == OrderSide::Buy { 96.0 } else { 100.0 }
                        );
                    }
                    assert_eq!(
                        record.status,
                        match status {
                            201 => RecoveryStatus::Unknown,
                            400 => RecoveryStatus::Rejected,
                            _ => RecoveryStatus::Unknown,
                        }
                    );
                    assert_eq!(update.is_none(), status == 503);
                    if status == 400 {
                        let expected = "predict_validation:create_order_fill_or_kill_not_supported";
                        assert_eq!(update.unwrap().reason, expected);
                        assert_eq!(
                            record.details.as_ref().unwrap().rejection_reason.as_deref(),
                            Some(expected)
                        );
                        let saved =
                            std::fs::read_to_string(dir.path().join("execution-recovery.jsonl"))
                                .unwrap();
                        let last: PredictRecoveryRecord =
                            serde_json::from_str(saved.lines().last().unwrap()).unwrap();
                        assert_eq!(
                            last.details.unwrap().rejection_reason.as_deref(),
                            Some(expected)
                        );
                        assert!(!saved.contains("secret echoed"));
                        let mut legacy = serde_json::to_value(&record).unwrap();
                        legacy["details"]
                            .as_object_mut()
                            .unwrap()
                            .remove("rejectionReason");
                        let restored: PredictRecoveryRecord =
                            serde_json::from_value(legacy).unwrap();
                        assert!(restored.details.unwrap().rejection_reason.is_none());
                    }
                    if status == 503 {
                        let original_hash = record.order_hash.clone();
                        let (independent, _) = session.submit(&intent, &context).await.unwrap();
                        assert_ne!(independent, id);
                        assert_eq!(
                            session.assembly.state.records()[&id].order_hash,
                            original_hash
                        );
                        assert_ne!(
                            session.assembly.state.records()[&independent].order_hash,
                            original_hash
                        );
                        assert_eq!(posts.load(Ordering::SeqCst), 2);
                        let mut oversized = intent.clone();
                        oversized.quantity = 1000.;
                        assert!(session.submit(&oversized, &context).await.is_err());
                        assert_eq!(posts.load(Ordering::SeqCst), 2);
                    }
                    if status == 201 {
                        let mut pending = session.assembly.state.records()[&id].clone();
                        pending.details.as_mut().unwrap().pending_cancel = true;
                        session.assembly.state.append(&pending).unwrap();
                        session.submit(&intent, &context).await.unwrap();
                        assert!(
                            session.assembly.state.records()[&id]
                                .details
                                .as_ref()
                                .unwrap()
                                .pending_cancel
                        );
                        assert_eq!(posts.load(Ordering::SeqCst), 2);
                    }
                }
                server.abort();
            }
        }
    }
    #[test]
    fn foreign_account_and_unisolatable_proceeds_keep_account_protected() {
        use super::super::{account::integer, account_stream::WalletEvent};
        let (mut session, _dir, mut submitted, _) = capture_fixture();
        submitted["walletAddress"] = "0x1111111111111111111111111111111111111111".into();
        session.account_stream = Some(AccountStream::mock(vec![AccountStreamMessage::Event(
            WalletEvent::parse(submitted).unwrap(),
        )]));
        assert!(
            session
                .apply_stream_messages()
                .unwrap_err()
                .to_string()
                .contains("account identity")
        );
        assert!(!session.account.ready);
        assert!(session.account.positions.is_empty());
        session.account.ready = true;
        assert!(
            session
                .defer_read_error(anyhow::anyhow!("foreign account recovery"))
                .is_err()
        );
        assert!(!session.account.ready);
        let (mut session, _dir, mut submitted, mut success) = capture_fixture();
        let mut sale = session.assembly.state.records()["c-1"].clone();
        let d = sale.details.as_mut().unwrap();
        d.intent.side = OrderSide::Sell;
        std::mem::swap(&mut d.maker_amount, &mut d.taker_amount);
        session.assembly.state.append(&sale).unwrap();
        session
            .account
            .positions
            .insert("123".into(), integer("1300000000000000000").unwrap());
        for raw in [&mut submitted, &mut success] {
            raw["details"]["quoteType"] = "ASK".into();
            raw["isMaker"] = true.into();
        }
        success["fee"] = json!({"amountWei":"0","type":"COLLATERAL"});
        session
            .apply_execution_event(&WalletEvent::parse(success).unwrap())
            .unwrap();
        let mut dependent = order("dependent-buy");
        let d = dependent.details.as_mut().unwrap();
        d.filled_wei = "0".into();
        d.net_filled_wei = "0".into();
        d.maker_amount = "6000000000000000000".into();
        d.taker_amount = "10000000000000000000".into();
        session.assembly.state.append(&dependent).unwrap();
        session
            .account
            .recompute_available(&session.assembly.state)
            .unwrap();
        let cash = session.account.collateral;
        submitted["type"] = "orderTransactionFailed".into();
        session
            .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
            .unwrap();
        assert_eq!(session.account.collateral, cash);
        assert!(session.account.reconciliation_frozen);
        assert!(!session.ready(pm_market_data::time::now_ns()));
        assert!(
            session.assembly.state.records()["c-1"]
                .details
                .as_ref()
                .unwrap()
                .needs_verification(session.assembly.state.session_id)
        );
    }

    #[test]
    fn legacy_failed_record_keeps_applied_effect_without_inventing_venue_authority() {
        use super::super::{
            account::Account,
            account_stream::WalletEvent,
            settlement::{Phase, Source, reduce},
        };
        let (mut session, dir, submitted, _) = capture_fixture();
        session
            .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
            .unwrap();
        let mut failure = WalletEvent::parse(submitted)
            .unwrap()
            .execution()
            .unwrap()
            .unwrap();
        failure.phase = Phase::Failed;
        failure.source = Source::Venue;
        failure.fact = None;
        let previous = session.assembly.state.records()["c-1"].clone();
        let (failed, _) = reduce(&previous, &failure, pm_market_data::time::now_ns())
            .unwrap()
            .unwrap();
        session
            .account
            .apply_transition(&previous, &failed, &failure.settlement_id)
            .unwrap();
        let mut legacy = serde_json::to_value(&failed).unwrap();
        let details = legacy["details"].as_object_mut().unwrap();
        for key in ["submittedSession", "approvalScope", "verificationRequired"] {
            details.remove(key);
        }
        for entry in details["settlements"].as_object_mut().unwrap().values_mut() {
            entry.as_object_mut().unwrap().remove("evidence");
            entry.as_object_mut().unwrap().remove("revision");
        }
        let failed: PredictRecoveryRecord = serde_json::from_value(legacy).unwrap();
        let d = failed.details.as_ref().unwrap();
        assert_eq!(
            d.settlements[&failure.settlement_id].evidence.source,
            Source::Legacy
        );
        assert!(d.needs_verification(session.assembly.state.session_id));
        session.assembly.state.append(&failed).unwrap();
        session
            .account
            .recompute_available(&session.assembly.state)
            .unwrap();
        session
            .assembly
            .state
            .save_account_baseline(&session.account)
            .unwrap();
        let identity = serde_json::from_slice(
            &std::fs::read(dir.path().join("predict-execution.json")).unwrap(),
        )
        .unwrap();
        session.account.positions.retain(|_, q| !q.is_zero());
        let expected = (
            session.account.positions.clone(),
            session.account.collateral,
            session.account.free_collateral,
        );
        drop(session);
        let state =
            super::super::execution_state::PredictExecutionState::open(dir.path(), &identity)
                .unwrap();
        let mut restored = Account::default();
        restored.restore_baseline(&state).unwrap();
        assert_eq!(
            (
                restored.positions,
                restored.collateral,
                restored.free_collateral
            ),
            expected
        );
        assert!(
            state.records()["c-1"]
                .details
                .as_ref()
                .unwrap()
                .needs_verification(state.session_id)
        );
    }
    #[test]
    fn partial_cancel_and_expire_release_only_remainder_and_keep_late_fills() {
        use super::super::{account::integer, account_stream::WalletEvent};
        for control in ["orderCancelled", "orderExpired"] {
            let (mut session, _dir, submitted, _) = capture_fixture();
            let mut record = session.assembly.state.records()["c-1"].clone();
            let d = record.details.as_mut().unwrap();
            d.intent.quantity = 2.;
            d.maker_amount = "1924000000000000000".into();
            d.taker_amount = "2000000000000000000".into();
            d.pending_cancel = true;
            session.assembly.state.append(&record).unwrap();
            session
                .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
                .unwrap();
            assert_eq!(session.account.free_collateral, 3.076);
            let mut ended = submitted.clone();
            ended["type"] = control.into();
            ended["reason"] = "selfTradePrevention".into();
            let terminal_update = session
                .apply_execution_event(&WalletEvent::parse(ended).unwrap())
                .unwrap()
                .unwrap();
            if control == "orderCancelled" {
                assert_eq!(terminal_update.reason, "selfTradePrevention");
            }
            let position = session.account.positions["123"];
            assert_eq!(session.account.free_collateral, 3.7494);
            assert_eq!(session.assembly.state.active_records().count(), 1);
            let session_id = session.assembly.state.session_id;
            session.assembly.state.session_id += 1;
            assert!(session.assembly.state.market_needs_verification("123"));
            session.assembly.state.session_id = session_id;
            assert!(
                !session.assembly.state.records()["c-1"]
                    .details
                    .as_ref()
                    .unwrap()
                    .pending_cancel
            );
            let mut late = submitted;
            late["settlementId"] = "late-fill".into();
            late["fill"]["executedSizeWei"] = "700000000000000000".into();
            late["fill"]["executedValueWei"] = "673400000000000000".into();
            session
                .apply_execution_event(&WalletEvent::parse(late.clone()).unwrap())
                .unwrap();
            assert!(session.account.positions["123"] > position);
            assert_eq!(
                session.account.collateral,
                integer("5000000000000000000").unwrap()
            );
            assert_eq!(session.account.free_collateral, 3.076);
            let saved = session.assembly.state.records()["c-1"].clone();
            assert!(terminal(saved.status));
            assert_eq!(
                saved.details.as_ref().unwrap().filled_wei,
                "2000000000000000000"
            );
            assert!(
                session
                    .apply_execution_event(&WalletEvent::parse(late).unwrap())
                    .unwrap()
                    .is_none()
            );
        }
    }
}

impl Session {
    /// probe 在收到公共业务回调后启动撤单，其余重试继续使用同一计划。
    pub fn use_external_cancel_trigger(&mut self) {
        self.manual_cancels = true;
    }

    fn configure_journal(&mut self) -> Result<()> {
        if self.manual_cancels && !self.dry_run() {
            self.assembly
                .state
                .start_journal_sync(Duration::from_millis(self.config.journal_sync_interval_ms))?;
        }
        Ok(())
    }

    pub async fn start(config: &crate::config::RuntimeConfig) -> Result<Option<Self>> {
        let Some(assembly) = assemble(config, &ProcessSecretProvider)? else {
            return Ok(None);
        };
        let execution = config.predict_execution.clone();
        let wallet = WalletExecution::new(&execution, &assembly.secrets)?;
        let rpc = PredictRpc::new(&execution, &assembly.secrets)?;
        wallet.verify(&rpc).await?;
        let mut rest = PredictRest::new(&execution, &assembly.secrets)?;
        if config.strategy_name == pm_strategies::SYMMETRIC_MAKER_V2 && !execution.dry_run {
            rest.enable_maker_http(&execution)?;
        }
        rest.authenticate(&wallet).await?;
        let sequence = u64::try_from(pm_market_data::time::now_ns())?;
        let mut session = Self {
            assembly,
            rest,
            rpc,
            account: Account::default(),
            wallet,
            config: execution,
            markets: BTreeMap::new(),
            instruments: BTreeMap::new(),
            preparing: Default::default(),
            preparing_quotes: Default::default(),
            sequence,
            last_refresh: Instant::now() - Duration::from_secs(3),
            maker_balance_rejected_at: None,
            ledgers: BTreeMap::new(),
            cancel_policy: pm_control::GtcSettings {
                cancel_mode: config.gtc_cancel_mode,
                cancel_after_ms: config.gtc_cancel_after_ms,
                cancel_retry_interval_ms: config.gtc_cancel_retry_interval_ms,
            },
            manual_cancels: pm_strategies::create_strategy(
                &config.strategy_name,
                Some(config.strategy_config()?),
            )?
            .manages_orders(),
            account_stream: None,
            refresh_deferred: false,
            recovery_task: None,
            ready_recovery: None,
            recovery_revision: 0,
            revision: 0,
            retry: Default::default(),
            reauth_attempted: false,
            requests: Default::default(),
            ready_request: None,
            ladder: None,
            pending_submit_batches: 0,
            pending_cancel_results: 0,
            command_updates: Default::default(),
            lock_deadlines: Default::default(),
            cancel_backoff: Default::default(),
            failed_cancels: Default::default(),
            removed_quotes: Default::default(),
            released_slots: Default::default(),
            closing: false,
        };
        session.configure_journal()?;
        session.account.restore_baseline(&session.assembly.state)?;
        if let Some(jwt) = session.rest.auth_token().map(str::to_owned) {
            session.account.stream_required = true;
            session.account_stream = Some(AccountStream::spawn(
                session
                    .config
                    .websocket_url
                    .clone()
                    .expect("validated websocketUrl"),
                session.rest.api_key().map(str::to_owned),
                jwt,
            ));
        }
        session.retire_restored_quotes()?;
        if let Err(error) = session.refresh().await {
            session.defer_read_error(error)?;
        }
        session.rest.warmup().await;
        Ok(Some(session))
    }

    // removed 释放金额及净仓。笔数保护独立于账本，绝不延迟补单到 WS 到达。
    fn release_slot(&mut self, id: &str) {
        if let Some((market, ..)) = self.removed_quotes.remove(id) {
            self.released_slots.insert(market);
        }
    }

    pub(super) fn take_released_slots(&mut self) -> std::collections::BTreeSet<String> {
        let now = Instant::now();
        self.removed_quotes.retain(|_, (market, _, until)| {
            if *until > now {
                return true;
            }
            self.released_slots.insert(market.clone());
            false
        });
        std::mem::take(&mut self.released_slots)
    }

    pub(super) fn inflight_counts(&self, market: &str) -> [usize; 2] {
        let mut counts = [0; 2];
        let mut add = |side: Outcome| counts[usize::from(side == Outcome::No)] += 1;
        for r in self
            .assembly
            .state
            .active_records()
            .filter(|r| !terminal(r.status))
        {
            if let Some(d) = &r.details
                && d.intent.market_id == market
                && d.intent.side == OrderSide::Buy
            {
                add(d.intent.outcome);
            }
        }
        // 与净仓快照一致，账户上同市场的其他买单占笔数，但本会话不撤外部订单。
        for (hash, order) in &self.account.orders {
            if order.status != "OPEN"
                || order.side() != 0
                || order.market_id.to_string() != market
                || self.assembly.state.by_hash.contains(hash)
            {
                continue;
            }
            for outcome in [Outcome::Yes, Outcome::No] {
                if Self::token_id(&self.markets, &self.assembly.state, market, outcome).as_deref()
                    == Some(order.token_id())
                {
                    add(outcome);
                    break;
                }
            }
        }
        for q in self.preparing_quotes.values() {
            if q.market_id == market && q.side == OrderSide::Buy {
                add(q.outcome);
            }
        }
        let now = Instant::now();
        for (m, outcome, until) in self.removed_quotes.values() {
            if m == market && *until > now {
                add(*outcome);
            }
        }
        counts
    }

    pub fn dry_run(&self) -> bool {
        self.config.dry_run
    }

    pub fn ready(&self, now: i64) -> bool {
        self.account.fresh(now) && self.assembly.state.check_journal().is_ok()
    }

    pub(super) fn submit_block_reason(
        &self,
        maker_buy: bool,
        market: &str,
    ) -> Option<&'static str> {
        let in_market = |id: &String| {
            self.assembly.state.records().get(id).is_some_and(|r| {
                !terminal(r.status)
                    && r.details
                        .as_ref()
                        .is_some_and(|d| d.intent.market_id == market)
            })
        };
        if maker_buy && self.maker_balance_rejected_at.is_some() {
            Some("predict_collateral_pending")
        } else if maker_buy
            && (self.failed_cancels.iter().any(in_market)
                || self.cancel_backoff.iter().any(|(id, gate)| {
                    // 半秒还没有撤单结果时先停同市场新单，仍接收本次 HTTP 回执。
                    matches!(gate, requests::CancelGate::InFlight(start, _) if start.elapsed() >= Duration::from_millis(500))
                        && in_market(id)
                }))
        {
            Some("predict_cancel_unresolved")
        } else if !self.rest.limits.allows(Route::Submit) {
            Some("predict_rate_limit")
        } else {
            None
        }
    }

    pub async fn refresh(&mut self) -> Result<Vec<OrderUpdate>> {
        ensure!(
            !self.account.projection_invalid,
            "Predict journal projection requires restart"
        );
        let now = pm_market_data::time::now_ns();
        let first = self
            .account
            .refresh(
                &self.rest,
                &self.rpc,
                self.wallet.trading_account(),
                &mut self.assembly.state,
                now,
            )
            .await;
        let updates = match first {
            Err(error)
                if error
                    .downcast_ref::<super::rest::SessionExpired>()
                    .is_some() =>
            {
                self.rest.authenticate(&self.wallet).await?;
                self.restart_account_stream();
                self.account
                    .refresh(
                        &self.rest,
                        &self.rpc,
                        self.wallet.trading_account(),
                        &mut self.assembly.state,
                        pm_market_data::time::now_ns(),
                    )
                    .await?
            }
            other => other?,
        };
        self.finish_refresh(updates)
    }

    // 只清理本实例日志中旧会话的报价，不依赖市场发现、开盘价或策略重放。
    fn retire_restored_quotes(&mut self) -> Result<()> {
        let state = &self.assembly.state;
        let ids: Vec<_> = state
            .active_records()
            .filter(|r| {
                !terminal(r.status)
                    && r.details.as_ref().is_some_and(|d| {
                        d.intent.post_only && d.submitted_session != state.session_id
                    })
            })
            .map(|r| r.client_order_id.clone())
            .collect();
        self.start_cancels(&ids)?;
        Ok(())
    }

    fn finish_refresh(&mut self, updates: Vec<OrderUpdate>) -> Result<Vec<OrderUpdate>> {
        // 只有已通过版本和账户校验的快照，才能允许对仍在挂的订单再次撤单。
        self.failed_cancels.retain(|id| {
            self.assembly
                .state
                .records()
                .get(id)
                .is_some_and(|r| !terminal(r.status))
        });
        self.cancel_backoff.retain(|id, gate| {
            let Some(record) = self.assembly.state.records().get(id) else {
                return false;
            };
            if terminal(record.status) {
                return false;
            }
            if let requests::CancelGate::Verifying { at, .. }
            | requests::CancelGate::Reconcile(at) = gate
            {
                let open = record
                    .order_hash
                    .as_ref()
                    .and_then(|hash| self.account.orders.get(&hash.to_ascii_lowercase()));
                if open.is_some_and(|order| {
                    order.status == "OPEN"
                        && record.details.as_ref().and_then(|d| d.order_id.as_ref())
                            == Some(&order.id)
                }) {
                    *gate = requests::CancelGate::RetryAt(*at);
                }
            }
            true
        });
        self.revision = self.revision.wrapping_add(1);
        self.last_refresh = Instant::now();
        self.maker_balance_rejected_at = None;
        self.retry.reset();
        self.reauth_attempted = false;
        self.select_history()?;
        self.sync_orders(&updates)?;
        // 对账可能刚补到旧报价的订单号。重用同一撤单计划，保留锁和重试间隔。
        self.retire_restored_quotes()?;
        // 归档故障时优先处理停机撤单，禁止继续发布快照。
        if !self.account.projection_invalid
            && !(self.closing && self.assembly.state.checkpoint_outstanding())
            && let Err(error) = self
                .assembly
                .state
                .checkpoint_account(&self.account, !self.closing)
        {
            self.account.projection_invalid = true;
            self.account.freeze();
            return Err(error);
        }
        let archived = &self.assembly.state.archived_markets;
        self.ledgers.retain(|id, _| !archived.contains_key(id));
        self.markets.retain(|id, _| !archived.contains_key(id));
        self.instruments.retain(|id, _| !archived.contains_key(id));
        Ok(updates)
    }

    fn select_history(&mut self) -> Result<()> {
        let state = &mut self.assembly.state;
        let cutoff = self
            .account
            .updated_at_ns
            .saturating_sub(super::account::history::HOT_WINDOW_NS);
        let mut markets = self.account.archive_candidates(state)?;
        // 仅预热、从未发单的市场没有订单索引，也应在过期后释放执行元数据。
        if self.account.ready {
            self.instruments.retain(|id, m| {
                if m.expiry_ns < cutoff
                    && !state.market_activity.contains_key(id)
                    && !state.archived_markets.contains_key(id)
                    && !self.ledgers.contains_key(id)
                    && !self.preparing.contains(id)
                    && !self.preparing_quotes.values().any(|q| &q.market_id == id)
                {
                    self.markets.remove(id);
                    return false;
                }
                true
            });
        }
        for (id, m) in &self.instruments {
            if m.expiry_ns >= cutoff {
                markets.exclude(&state.archived_markets, id);
            }
        }
        for id in self
            .preparing
            .iter()
            .chain(self.preparing_quotes.values().map(|q| &q.market_id))
        {
            markets.exclude(&state.archived_markets, id);
        }
        if !self.account.ready {
            markets.archive.clear();
        }
        state.install_history(markets);
        state.archive_cutoff = cutoff;
        state.archive_proof = self.account.last_inventory_adjustment.clone();
        Ok(())
    }

    // 仅唤醒；保持 poll 先处理钱包消息、再处理请求结果的顺序。
    pub(crate) async fn wait_for_activity(&mut self) {
        if self.ready_request.is_some()
            || self.ready_recovery.is_some()
            || self.ladder.as_ref().is_some_and(|q| !q.updates.is_empty())
        {
            return;
        }
        tokio::select! {
            _ = async {
                match self.account_stream.as_mut() {
                    Some(stream) => stream.wait_for_message().await,
                    None => std::future::pending().await,
                }
            } => {},
            result = self.requests.join_next(), if !self.requests.is_empty() => {
                self.ready_request = result;
            }
            result = async { self.recovery_task.as_mut().unwrap().await }, if self.recovery_task.is_some() => {
                self.ready_recovery = Some(result);
                self.recovery_task = None;
            }
        }
    }

    pub(super) fn flush_idle_controls(&mut self) -> Result<()> {
        if self.closing && self.assembly.state.checkpoint_outstanding() {
            return self.assembly.state.check_log();
        }
        if self.preparing_quotes.is_empty() {
            self.assembly.state.flush_control(false)?;
        }
        Ok(())
    }

    pub async fn poll(&mut self) -> Result<Vec<OrderUpdate>> {
        let preparing = !self.preparing_quotes.is_empty();
        self.flush_idle_controls()?;
        let mut updates = self
            .ladder
            .as_mut()
            .map(|q| std::mem::take(&mut q.updates))
            .unwrap_or_default();
        updates.extend(self.apply_stream_messages()?);
        updates.extend(self.poll_requests()?);
        if preparing {
            self.assembly
                .state
                .flush_control(!self.preparing_quotes.is_empty())?;
        }
        if !updates.is_empty() && !self.refresh_deferred {
            if updates.iter().any(|u| {
                (!self.manual_cancels && u.status == pm_contracts::OrderEventStatus::Accepted)
                    || u.fill_correction.as_ref().is_some_and(|c| {
                        c.reason == pm_contracts::FillCorrectionReason::SettlementFailed
                    })
            }) {
                self.dispatch_due_cancels()?;
            }
            self.refresh_deferred = true;
            return Ok(updates);
        }
        const RECOVERY_INTERVAL: Duration = Duration::from_secs(2);
        let session = self.assembly.state.session_id;
        let recovering = !self.account.ready
            || self.assembly.state.active_records().any(|r| {
                let Some(d) = &r.details else { return false };
                if d.needs_verification(session) {
                    return true;
                }
                if !d.pending_cancel || terminal(r.status) {
                    return false;
                }
                // 新报价先等一个对账周期接收订单号，超时仍由账户核对接管。
                if d.intent.post_only
                    && d.order_id.is_none()
                    && d.submitted_session == session
                    && pm_market_data::time::now_ns().saturating_sub(d.created_at_ns)
                        < RECOVERY_INTERVAL.as_nanos() as i64
                {
                    return false;
                }
                !matches!(
                    self.cancel_backoff.get(&r.client_order_id),
                    Some(
                        requests::CancelGate::InFlight(..)
                            | requests::CancelGate::Verifying { .. }
                            | requests::CancelGate::Checking
                    )
                )
            });
        // 余额拒单优先等结算事件。没有后续回报时，复用现有账户核对流程。
        let mut refresh_due = self
            .maker_balance_rejected_at
            .is_some_and(|at| at.elapsed() >= RECOVERY_INTERVAL)
            || self.last_refresh.elapsed()
                >= if recovering {
                    RECOVERY_INTERVAL
                } else {
                    Duration::from_secs(60)
                };
        let recovery = self.ready_recovery.take().or_else(|| {
            self.recovery_task
                .as_mut()
                .and_then(futures_util::FutureExt::now_or_never)
        });
        if let Some(result) = recovery {
            self.recovery_task = None;
            updates.extend(self.apply_stream_messages()?);
            match result? {
                Ok(data) if self.recovery_revision == self.revision => {
                    let recovered = self.account.apply_refresh(
                        data,
                        self.wallet.trading_account(),
                        &mut self.assembly.state,
                        pm_market_data::time::now_ns(),
                    )?;
                    updates.extend(self.finish_refresh(recovered)?);
                    refresh_due = false;
                }
                Ok(_) => {
                    self.retry.defer_stale_read();
                    self.last_refresh = Instant::now() - Duration::from_secs(61);
                }
                Err(error)
                    if error
                        .downcast_ref::<super::rest::SessionExpired>()
                        .is_some() =>
                {
                    ensure!(
                        !self.reauth_attempted,
                        "Predict private session still unauthorized after renewal"
                    );
                    self.start_reauthentication();
                }
                Err(error) => self.defer_read_error(error)?,
            }
        }
        if (!refresh_due || !self.retry.due())
            && self.recovery_task.is_none()
            && !self.reauth_attempted
        {
            self.check_due_cancels();
        }
        if refresh_due
            && self.recovery_task.is_none()
            && self.retry.due()
            && !self.reauth_attempted
            && self.rest.limits.allows(Route::TradingRead)
            && self.rest.limits.allows(Route::Other)
        {
            let request = super::recovery::ReadRequest::new(&self.account, &self.assembly.state)?;
            let (rest, rpc, wallet) = (
                self.rest.clone(),
                self.rpc.clone(),
                self.wallet.trading_account(),
            );
            self.recovery_revision = self.revision;
            self.recovery_task = Some(tokio::spawn(async move {
                tokio::time::timeout(Duration::from_secs(45), request.read(rest, rpc, wallet))
                    .await
                    .unwrap_or_else(
                        |_| Err(super::recovery::Retryable { retry_after: None }.into()),
                    )
            }));
        }
        self.refresh_deferred = false;
        self.dispatch_due_cancels()?;
        Ok(updates)
    }

    fn dispatch_due_cancels(&mut self) -> Result<()> {
        let now = pm_market_data::time::now_ns();
        let ids: Vec<_> = self
            .assembly
            .state
            .active_records()
            .filter(|r| !terminal(r.status))
            .filter_map(|r| {
                let ledger = self.ledgers.get(&r.details.as_ref()?.intent.market_id)?;
                ledger
                    .cancel_due(&r.client_order_id, now)
                    .then(|| r.client_order_id.clone())
            })
            .collect();

        self.start_cancels(&ids)?;
        Ok(())
    }

    fn defer_read_error(&mut self, error: anyhow::Error) -> Result<()> {
        // 窗口由 REST 层单独计时，不能让对账的退避同时挡住撤单。
        if error.is::<RateLimited>() {
            return Ok(());
        }
        let Some(retry) = error.downcast_ref::<super::recovery::Retryable>() else {
            self.account.freeze();
            return Err(error);
        };
        self.retry.fail(retry);
        tracing::warn!(target: "predict_execution", %error, "venue recovery deferred; existing risk limits retained");
        Ok(())
    }

    fn restart_account_stream(&mut self) {
        if !self.account.stream_required {
            return;
        }
        if let (Some(url), Some(jwt)) = (&self.config.websocket_url, self.rest.auth_token()) {
            self.account.stream_connected = false;
            self.assembly.state.session_id = pm_market_data::time::now_ns();
            self.account_stream = Some(AccountStream::spawn(
                url.clone(),
                self.rest.api_key().map(str::to_owned),
                jwt.into(),
            ));
        }
    }

    fn apply_stream_messages(&mut self) -> Result<Vec<OrderUpdate>> {
        let messages = self
            .account_stream
            .as_mut()
            .map(AccountStream::drain)
            .unwrap_or_default();
        let mut updates = Vec::new();
        for message in messages {
            self.revision = self.revision.wrapping_add(1);
            if matches!(
                message,
                AccountStreamMessage::Disconnected | AccountStreamMessage::InvalidPayload
            ) {
                self.assembly.state.session_id = pm_market_data::time::now_ns();
            }
            if let AccountStreamMessage::Event(event) = &message {
                if let Some(id) = &event.order_id {
                    telemetry::diagnostic("predict_ws", id, "dequeued");
                }
                match self.apply_execution_event(event) {
                    Ok(Some(update)) => {
                        let isolated = self
                            .assembly
                            .state
                            .records()
                            .get(&update.client_order_id)
                            .and_then(|r| r.details.as_ref())
                            .is_some_and(|d| d.needs_verification(self.assembly.state.session_id));
                        updates.push(update);
                        if isolated {
                            continue;
                        }
                    }
                    Ok(None) => {}
                    Err(error) => {
                        self.account.freeze();
                        return Err(error);
                    }
                }
                if event.kind == super::account_stream::WalletEventKind::OrderTransactionSuccess {
                    if let Some(id) = event.event_id.as_deref() {
                        let confirmed = event.data["orderHash"]
                            .as_str()
                            .and_then(|hash| self.assembly.state.record_by_hash(hash))
                            .and_then(|r| r.details.as_ref())
                            .and_then(|d| d.settlements.get(id))
                            .is_some_and(|e| {
                                e.evidence.verified == Some(super::settlement::Phase::Confirmed)
                            });
                        if confirmed {
                            self.account.record_confirmation(id);
                            continue;
                        }
                    }
                }
            }
            self.account.apply_stream_message(message);
        }
        Ok(updates)
    }

    fn apply_execution_event(
        &mut self,
        event: &super::account_stream::WalletEvent,
    ) -> Result<Option<OrderUpdate>> {
        if event.kind == super::account_stream::WalletEventKind::OrderMarketMatchPlan {
            return Ok(None);
        }
        if super::compaction::retired_event(&self.assembly.state, event)? {
            return Ok(None);
        }
        ensure!(
            !self.account.projection_invalid,
            "Predict journal projection requires restart"
        );
        let record = event.data["orderHash"]
            .as_str()
            .and_then(|hash| self.assembly.state.record_by_hash(hash))
            .cloned();
        let Some(record) = record else {
            use super::account_stream::WalletEventKind;
            if let Some(hash) = event.data["orderHash"].as_str() {
                ensure!(
                    hash.parse::<alloy_primitives::B256>().is_ok(),
                    "Predict external event order hash invalid"
                );
                if event.event_id.as_ref().is_some_and(|id| {
                    self.account
                        .external_failed
                        .contains(&(hash.to_ascii_lowercase(), id.clone()))
                }) {
                    ensure!(
                        event.kind != WalletEventKind::OrderTransactionSuccess,
                        "Predict conflicting external settlement finality"
                    );
                    return Ok(None);
                }
                if event.event_id.as_ref().is_some_and(|id| {
                    self.account
                        .last_inventory_adjustment
                        .as_ref()
                        .is_some_and(|a| {
                            a.covered_settlements
                                .contains(&(hash.to_ascii_lowercase(), id.clone()))
                        })
                }) {
                    ensure!(
                        event.kind != WalletEventKind::OrderTransactionFailed,
                        "Predict conflicting external settlement finality"
                    );
                    return Ok(None);
                }
                let signals = self
                    .account
                    .external_signals
                    .entry(hash.to_ascii_lowercase())
                    .or_default();
                match event.kind {
                    WalletEventKind::OrderTransactionSubmitted
                    | WalletEventKind::OrderTransactionSuccess => {
                        let id = event.event_id.clone().ok_or_else(|| {
                            anyhow::anyhow!("Predict external settlement identity missing")
                        })?;
                        signals.insert(id);
                    }
                    WalletEventKind::OrderTransactionFailed => {
                        let id = event.event_id.as_ref().ok_or_else(|| {
                            anyhow::anyhow!("Predict external settlement identity missing")
                        })?;
                        signals.remove(id);
                        self.account
                            .external_failed
                            .insert((hash.to_ascii_lowercase(), id.clone()));
                    }
                    _ => {}
                }
            }
            self.revision = self.revision.wrapping_add(1);
            self.account.freeze();
            self.last_refresh = Instant::now() - Duration::from_secs(61);
            return Ok(None);
        };
        if let Some(account) = event.data["walletAddress"]
            .as_str()
            .or_else(|| event.data["maker"].as_str())
            .or_else(|| event.data["accountAddress"].as_str())
        {
            ensure!(
                account.eq_ignore_ascii_case(&self.wallet.trading_account().to_string()),
                "Predict stream account identity mismatch"
            );
        }
        let prior = record
            .details
            .as_ref()
            .and_then(|d| event.event_id.as_ref().and_then(|id| d.settlements.get(id)));
        let parsed = match event.execution_with_prior(prior) {
            Ok(fill) => fill,
            Err(error) => return self.quarantine_event(&record, event, &error.to_string()),
        };
        let Some(mut fill) = parsed else {
            use super::account_stream::WalletEventKind;
            let status = match event.kind {
                WalletEventKind::OrderAccepted => pm_contracts::OrderEventStatus::Accepted,
                WalletEventKind::OrderCancelled => pm_contracts::OrderEventStatus::Canceled,
                WalletEventKind::OrderExpired => pm_contracts::OrderEventStatus::Expired,
                WalletEventKind::OrderNotAccepted => pm_contracts::OrderEventStatus::Rejected,
                _ => {
                    return self.quarantine_event(
                        &record,
                        event,
                        "unknown order event requires venue verification",
                    );
                }
            };
            let d = record
                .details
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("Predict control event missing local order"))?;
            if event.kind == WalletEventKind::OrderCancelled
                && event.order_id.as_deref().is_none_or(str::is_empty)
            {
                if !terminal(record.status) {
                    self.escalate_cancel(&record.client_order_id);
                }
                return Ok(None);
            }
            ensure!(
                d.order_id
                    .as_ref()
                    .is_none_or(|id| Some(id) == event.order_id.as_ref()),
                "Predict control order identity mismatch"
            );
            if matches!(
                status,
                pm_contracts::OrderEventStatus::Canceled
                    | pm_contracts::OrderEventStatus::Expired
                    | pm_contracts::OrderEventStatus::Rejected
            ) {
                self.release_slot(&record.client_order_id);
            }
            // WS 撤单的累计量可能先于逐笔成交到达。只唤醒后台对账，不重复释放或直接记仓。
            if d.intent.post_only
                && event.kind == WalletEventKind::OrderCancelled
                && let (_, Some(filled)) = event.cancel_quantities()
                && filled > super::account::integer(&d.filled_wei)?
            {
                self.last_refresh = Instant::now() - Duration::from_secs(61);
            }
            // 成交已经证明订单被接受，迟到的入簿回报不能覆盖成交证据。
            let duplicate = if status == pm_contracts::OrderEventStatus::Accepted {
                d.execution_evidence.accepted_source.is_some()
            } else {
                d.order_status == status
            };
            if terminal(record.status) || duplicate {
                return Ok(None);
            }
            if event.kind == WalletEventKind::OrderCancelled
                && event.data["reason"] != "selfTradePrevention"
                && !self.confirm_cancel(&record, event)?
            {
                return Ok(None);
            }
            let mut next = record.clone();
            let d = next.details.as_mut().expect("record details");
            if status == pm_contracts::OrderEventStatus::Accepted {
                d.execution_evidence.execution_semantics_version = Some(2);
                d.execution_evidence.accepted_source = Some("wallet_order_accepted".into());
                d.execution_evidence
                    .accepted_at_ns
                    .get_or_insert(pm_market_data::time::now_ns());
            }
            if status == pm_contracts::OrderEventStatus::Rejected {
                d.rejection_reason = Some(
                    match event.data["reason"].as_str() {
                        Some("noMarketMatch") => "noMarketMatch",
                        Some("rejectedDuplicate") => "rejectedDuplicate",
                        Some("rejectedPostOnly") => "rejectedPostOnly",
                        _ => "venue_rejected",
                    }
                    .into(),
                );
            }
            d.order_id = event.order_id.clone();
            d.order_status = if status == pm_contracts::OrderEventStatus::Accepted
                && super::account::integer(&d.filled_wei)? > U256::ZERO
            {
                pm_contracts::OrderEventStatus::PartiallyFilled
            } else {
                status
            };
            next.status = match status {
                pm_contracts::OrderEventStatus::Canceled => {
                    super::execution_state::RecoveryStatus::Canceled
                }
                pm_contracts::OrderEventStatus::Expired => {
                    super::execution_state::RecoveryStatus::Expired
                }
                pm_contracts::OrderEventStatus::Rejected => {
                    super::execution_state::RecoveryStatus::Rejected
                }
                _ => super::execution_state::RecoveryStatus::Accepted,
            };
            if terminal(next.status) {
                d.pending_cancel = false;
            }
            next.updated_at_ns = pm_market_data::time::now_ns();
            let update = OrderUpdate {
                market_id: d.intent.market_id.clone(),
                instrument_id: d.intent.instrument_id.clone(),
                client_order_id: next.client_order_id.clone(),
                status: if d.order_status == pm_contracts::OrderEventStatus::Accepted
                    && d.execution_evidence.accepted_source.is_none()
                {
                    pm_contracts::OrderEventStatus::Submitted
                } else {
                    d.order_status
                },
                ts_event_ns: next.updated_at_ns,
                ts_init_ns: next.updated_at_ns,
                filled_quantity: super::account::units(super::account::net_filled(d)?)?,
                fill_correction: None,
                average_fill_price: None,
                reason: if event.data["reason"] == "selfTradePrevention"
                    && status == pm_contracts::OrderEventStatus::Canceled
                {
                    "selfTradePrevention".into()
                } else if status == pm_contracts::OrderEventStatus::Canceled {
                    "removed_confirmed_by_wallet".into()
                } else {
                    d.rejection_reason.clone().unwrap_or_default()
                },
            };
            self.commit_order_control(&next)?;
            return Ok(Some(update));
        };
        self.revision = self.revision.wrapping_add(1);
        fill.session = self.assembly.state.session_id;
        let d = record
            .details
            .as_ref()
            .context("Predict order details missing")?;
        if matches!(
            fill.phase,
            super::settlement::Phase::Confirmed | super::settlement::Phase::Failed
        ) {
            let verified = (|| -> Result<()> {
                ensure!(
                    fill.timestamp_ns.is_some_and(|t| t > 0),
                    "Predict terminal execution time missing"
                );
                let raw = &event.data["fill"];
                let number = |key: &str| -> Result<U256> {
                    super::account::integer(
                        raw[key].as_str().context("Predict terminal fill missing")?,
                    )
                };
                let (gross, price, value) = (
                    number("executedSizeWei")?,
                    number("executedPriceWei")?,
                    number("executedValueWei")?,
                );
                let amount = super::account::integer(if fill.side == OrderSide::Buy {
                    &d.taker_amount
                } else {
                    &d.maker_amount
                })?;
                ensure!(
                    gross > U256::ZERO
                        && gross <= amount
                        && value > U256::ZERO
                        && price > U256::ZERO
                        && price < U256::from(1_000_000_000_000_000_000u64),
                    "Predict terminal fill facts invalid"
                );
                if let Some(old) = prior.and_then(|e| e.fact.as_ref()) {
                    ensure!(
                        (gross, price, value) == (old.gross, old.price, old.value),
                        super::settlement::TERMINAL_FACT_CONFLICT
                    );
                }
                if let Some(market) = event.data["marketId"].as_u64() {
                    ensure!(
                        d.intent.market_id == market.to_string(),
                        "Predict execution market mismatch"
                    );
                }
                if let Some(token) = event.data["tokenId"].as_str() {
                    ensure!(d.token_id == token, "Predict execution token mismatch");
                }
                Ok(())
            })();
            if let Err(error) = verified {
                if fill.phase == super::settlement::Phase::Confirmed {
                    return self.quarantine_terminal(
                        &record,
                        event,
                        &error.to_string(),
                        Some(fill.phase),
                    );
                }
                return self.quarantine_event(&record, event, &error.to_string());
            }
            // 只有来自私有账户流且逐笔关联、事实校验成功的终态获得此来源。
            fill.source = super::settlement::Source::Wallet;
        }
        if d.submitted_session != fill.session
            && !fill.source.authoritative()
            && d.settlements
                .get(&fill.settlement_id)
                .is_none_or(|e| e.phase == super::settlement::Phase::Provisional)
        {
            return self.quarantine_event(
                &record,
                event,
                "prior session execution requires venue verification",
            );
        }
        let reduced =
            match super::settlement::reduce(&record, &fill, pm_market_data::time::now_ns()) {
                Ok(value) => value,
                Err(error) => return self.quarantine_event(&record, event, &error.to_string()),
            };
        let Some((next, update)) = reduced else {
            return Ok(None);
        };
        if !update.reason.is_empty() {
            return self.quarantine_event(&record, event, &update.reason);
        }
        // 旧市场的重复回报不重建账本。有真实变化时，先投影原记录，再应用差额。
        if !self
            .ledgers
            .get(&d.intent.market_id)
            .is_some_and(|l| l.orders().contains_key(&record.client_order_id))
        {
            self.sync_order(&record.client_order_id)?;
        }
        // 先追加恢复日志，再更新投影和发送通知。
        self.account.projection_invalid = true;
        self.assembly.state.ensure_account_baseline(&self.account)?;
        let mut candidate = self.account.clone();
        if let Err(error) = candidate
            .apply_transition(&record, &next, &fill.settlement_id)
            .and_then(|_| candidate.recompute_after(&self.assembly.state, Some(&next)))
        {
            self.account.projection_invalid = false;
            self.account.freeze();
            self.account.reconciliation_frozen = true;
            return self.quarantine_terminal(&record, event, &error.to_string(), Some(fill.phase));
        }
        self.assembly.state.append(&next)?;
        self.account = candidate;
        // 旧格式的零成交终态没有可注册的费率，首次真实成交由下面的 sync_order 建账。
        if let Some(ledger) = self.ledgers.get_mut(&update.market_id)
            && ledger.orders().contains_key(&update.client_order_id)
        {
            ledger.apply(&update)?;
        }
        if let Some(d) = &next.details
            && d.intent.post_only
            && d.filled_wei == d.taker_amount
        {
            self.release_slot(&next.client_order_id);
        }
        // candidate 已用同一条 next 算过预留资金。
        self.sync_order(&next.client_order_id)?;
        if fill.phase != super::settlement::Phase::Provisional {
            self.maker_balance_rejected_at = None;
        }
        if fill.phase == super::settlement::Phase::Confirmed {
            let d = next.details.as_ref().expect("settlement details");
            let entry = &d.settlements[&fill.settlement_id];
            let fee = entry.actual_fee.expect("confirmed fee");
            self.account
                .confirmed_fills
                .push(super::account::ConfirmedFill {
                    settlement_id: fill.settlement_id,
                    order_id: fill.order_id,
                    gross_shares: entry
                        .fact
                        .as_ref()
                        .expect("confirmed facts")
                        .gross
                        .to_string(),
                    fee_amount: fee.amount.to_string(),
                    fee_asset: fee.asset,
                    net_shares: entry.net.to_string(),
                });
            tracing::info!(target: "predict_execution", phase = "confirmed", estimated_fee = ?entry.estimated_fee,
                actual_fee = ?entry.actual_fee, net_wei = %entry.net, "settlement fee finalized");
        }
        self.account.projection_invalid = false;
        if d.intent.order_kind == OrderKind::Market
            && d.intent.time_in_force == pm_contracts::TimeInForce::Ioc
            && update.status == pm_contracts::OrderEventStatus::PartiallyFilled
        {
            // IOC 不挂簿；尽快异步核实终态以释放余量，不等待链上成功。
            self.last_refresh = Instant::now() - Duration::from_secs(61);
        }
        Ok(Some(update))
    }

    fn quarantine_event(
        &mut self,
        record: &super::execution_state::PredictRecoveryRecord,
        event: &super::account_stream::WalletEvent,
        reason: &str,
    ) -> Result<Option<OrderUpdate>> {
        self.quarantine_terminal(record, event, reason, None)
    }

    fn quarantine_terminal(
        &mut self,
        record: &super::execution_state::PredictRecoveryRecord,
        event: &super::account_stream::WalletEvent,
        reason: &str,
        terminal_seen: Option<super::settlement::Phase>,
    ) -> Result<Option<OrderUpdate>> {
        let id = event.event_id.as_deref().unwrap_or("");
        let verified = record
            .details
            .as_ref()
            .and_then(|d| d.settlements.get(id))
            .is_some_and(|e| e.evidence.verified.is_some());
        let (mut next, update) = super::settlement::quarantine(
            record,
            if verified { "" } else { id },
            reason,
            self.assembly.state.session_id,
            pm_market_data::time::now_ns(),
        )?;
        if let Some(entry) = next
            .details
            .as_mut()
            .and_then(|d| d.settlements.get_mut(id))
        {
            if terminal_seen.is_some() {
                entry.evidence.reported_terminal = terminal_seen;
            }
            if entry.fact.is_none() && entry.economic_at_ns.is_none() {
                entry.economic_at_ns = event.data["timestamp"]
                    .as_i64()
                    .and_then(|t| t.checked_mul(1_000_000))
                    .filter(|t| *t > 0);
            }
        }
        if &next == record {
            return Ok(Some(update));
        }
        self.account.projection_invalid = true;
        self.assembly.state.ensure_account_baseline(&self.account)?;
        let mut candidate = self.account.clone();
        if candidate
            .recompute_after(&self.assembly.state, Some(&next))
            .is_err()
        {
            candidate.freeze();
            candidate.reconciliation_frozen = true;
        }
        self.assembly.state.append(&next)?;
        candidate.projection_invalid = false;
        self.account = candidate;
        self.last_refresh = Instant::now() - Duration::from_secs(61);
        tracing::warn!(target: "predict_execution", order = %record.client_order_id, %reason, "execution evidence quarantined");
        Ok(Some(update))
    }

    fn commit_order_control(
        &mut self,
        next: &super::execution_state::PredictRecoveryRecord,
    ) -> Result<()> {
        self.account.projection_invalid = true;
        self.assembly.state.append_control(next)?;
        self.account.recompute_available(&self.assembly.state)?;
        self.sync_order(&next.client_order_id)?;
        self.account.projection_invalid = false;
        self.revision = self.revision.wrapping_add(1);
        Ok(())
    }

    fn token_id(
        markets: &BTreeMap<String, ExecutionMarket>,
        state: &super::execution_state::PredictExecutionState,
        market_id: &str,
        outcome: Outcome,
    ) -> Option<String> {
        markets
            .get(market_id)
            .map(|m| m.token(outcome).to_string())
            .or_else(|| {
                state.market_tokens.get(market_id)?[usize::from(outcome == Outcome::No)].clone()
            })
    }

    fn sync_balances(&mut self, changed_market: Option<&str>) -> Result<()> {
        for (market_id, ledger) in &mut self.ledgers {
            if changed_market.is_some_and(|id| id != market_id) {
                ledger.free_collateral = self.account.free_collateral;
                continue;
            }
            let position = |outcome| -> Result<f64> {
                let token = Self::token_id(&self.markets, &self.assembly.state, market_id, outcome);
                super::account::units(
                    token
                        .as_ref()
                        .and_then(|t| self.account.positions.get(t))
                        .copied()
                        .unwrap_or(U256::ZERO),
                )
            };
            ledger.reconcile_balances(
                position(Outcome::Yes)?,
                position(Outcome::No)?,
                self.account.free_collateral,
            )?;
        }
        Ok(())
    }

    fn sync_orders(&mut self, updates: &[OrderUpdate]) -> Result<()> {
        let state = &self.assembly.state;
        let mut ids: std::collections::BTreeSet<_> = state
            .projected_records(false)
            .map(|r| &r.client_order_id)
            .collect();
        // 本轮刚变成零成交终态的订单已经移出活跃集合，仍需通知账本释放余量。
        ids.extend(updates.iter().map(|u| &u.client_order_id));
        for id in ids {
            let record = state
                .records()
                .get(id)
                .context("Predict refreshed order missing")?;
            Self::project_order(
                &mut self.ledgers,
                &self.cancel_policy,
                self.manual_cancels,
                record,
            )?;
        }
        self.sync_balances(None)
    }

    fn sync_order(&mut self, id: &str) -> Result<()> {
        let record = self
            .assembly
            .state
            .records()
            .get(id)
            .context("Predict order missing")?;
        if terminal(record.status) {
            self.cancel_backoff.remove(id);
            self.failed_cancels.remove(id);
            self.lock_deadlines.remove(id);
        }
        Self::project_order(
            &mut self.ledgers,
            &self.cancel_policy,
            self.manual_cancels,
            record,
        )?;
        let market = record.details.as_ref().map(|d| d.intent.market_id.clone());
        self.sync_balances(market.as_deref())
    }

    fn project_order(
        ledgers: &mut BTreeMap<String, pm_nautilus::ledger::ExecutionLedger>,
        policy: &pm_control::GtcSettings,
        manual_cancels: bool,
        record: &super::execution_state::PredictRecoveryRecord,
    ) -> Result<()> {
        let Some(d) = &record.details else {
            return Ok(());
        };
        let ledger = ledgers
            .entry(d.intent.market_id.clone())
            .or_insert_with(|| {
                let mut ledger =
                    pm_nautilus::ledger::ExecutionLedger::new(d.intent.market_id.clone());
                ledger.gtc_cancel_mode = policy.cancel_mode;
                ledger.gtc_cancel_after_ns = (policy.cancel_after_ms * 1_000_000) as i64;
                ledger.cancel_retry_ns = (policy.cancel_retry_interval_ms * 1_000_000) as i64;
                ledger
            });
        if !ledger.orders().contains_key(&record.client_order_id) {
            if terminal(record.status) && d.fee_rate_bps.is_none() && d.settlements.is_empty() {
                return Ok(());
            }
            ledger.register(
                record.client_order_id.clone(),
                d.intent.clone(),
                d.created_at_ns,
            )?;
            if manual_cancels {
                ledger.hold_quote(&record.client_order_id);
            }
        }
        let filled = super::account::units(super::account::net_filled(d)?)?;
        let prior = &ledger.orders()[&record.client_order_id];
        let previous = prior.filled;
        // REST 对账直接投影最新记录，也要让已全额撮合的账本订单恢复为可撤。
        let reopened =
            prior.status == pm_contracts::OrderEventStatus::Filled && !terminal(record.status);
        ledger.apply_observed(
            &OrderUpdate {
                market_id: d.intent.market_id.clone(),
                instrument_id: d.intent.instrument_id.clone(),
                client_order_id: record.client_order_id.clone(),
                status: if d.order_status == pm_contracts::OrderEventStatus::Accepted
                    && d.execution_evidence.accepted_source.is_none()
                {
                    pm_contracts::OrderEventStatus::Submitted
                } else {
                    d.order_status
                },
                ts_event_ns: record.updated_at_ns,
                ts_init_ns: record.updated_at_ns,
                filled_quantity: filled,
                fill_correction: (filled < previous).then(|| pm_contracts::FillCorrection {
                    correction_id: format!(
                        "projection:{}:{}",
                        record.updated_at_ns, d.net_filled_wei
                    ),
                    expected_filled_quantity: previous,
                    reason: if reopened {
                        pm_contracts::FillCorrectionReason::SettlementFailed
                    } else {
                        pm_contracts::FillCorrectionReason::FeeFinalized
                    },
                }),
                average_fill_price: None,
                reason: String::new(),
            },
            d.execution_evidence.accepted_source.is_some(),
        )?;
        if !manual_cancels && d.execution_evidence.accepted_source.is_some() {
            ledger.arm_ack_cancel(&record.client_order_id, record.updated_at_ns)?;
        }
        if let Some(command) = &d.execution_evidence.last_command {
            if command
                .attempt
                .is_some_and(|n| n > ledger.orders()[&record.client_order_id].cancel_attempts)
            {
                ledger.restore_cancel_dispatch(
                    &record.client_order_id,
                    d.execution_evidence.cancel_attempts,
                    d.execution_evidence
                        .cancel_dispatched_ns
                        .unwrap_or(command.ts_init_ns),
                )?;
            }
            ledger.apply_command(command)?;
        }
        if let (Some(received), Some(delay)) = (
            d.execution_evidence.lock_received_ns,
            d.execution_evidence.lock_delay_ns,
        ) {
            if let Some(at) = i64::try_from(delay)
                .ok()
                .and_then(|delay| received.checked_add(delay))
            {
                ledger.constrain_cancel(&record.client_order_id, at)?;
            }
        }
        if d.pending_cancel {
            ledger.plan_cancel(&record.client_order_id, pm_market_data::time::now_ns())?;
        }
        Ok(())
    }

    pub async fn prepare_market(&mut self, m: &PredictMarket, now: i64) -> Result<()> {
        let id = m
            .market_id
            .parse::<u64>()
            .map_err(|_| anyhow::anyhow!("Predict execution market id invalid"))?;
        let data = self.rest.market(id).await?;
        let market = ExecutionMarket::from_response(
            &data,
            id,
            self.config.chain_id.unwrap_or(match self.config.network {
                super::execution_config::PredictNetwork::Mainnet => 56,
                super::execution_config::PredictNetwork::Testnet => 97,
            }),
            [m.yes_id.clone(), m.no_id.clone()],
            now,
            m.expiry_ns,
        )?;
        let (neg, yield_bearing) = market.flags();
        let contract = chain::conditional_tokens(self.rpc.chain_id(), neg, yield_bearing)?;
        for outcome in [Outcome::Yes, Outcome::No] {
            self.account
                .register_token_contract(market.token(outcome).to_string(), contract);
        }
        self.revision = self.revision.wrapping_add(1);
        self.markets.insert(m.market_id.clone(), market);
        Ok(())
    }

    pub fn snapshot(
        &self,
        market: &MarketContext,
        now: i64,
    ) -> Result<pm_contracts::ExecutionSnapshot> {
        let metadata = self
            .markets
            .get(&market.market_id)
            .ok_or_else(|| anyhow::anyhow!("Predict execution market not prepared"))?;
        let mut snapshot = self.account.snapshot(
            market,
            [metadata.token(Outcome::Yes), metadata.token(Outcome::No)],
            &self.assembly.state,
            now,
        )?;
        // 准备中的买单尚未入账，须和对账发现的挂单相加，不能只取两者较大值。
        for q in self
            .preparing_quotes
            .values()
            .filter(|q| q.side == OrderSide::Buy)
        {
            // 准备中的限价单共享全账户余额，派发后由账本接管预留。
            if let Some(price) = q.reserved_price {
                snapshot.free_collateral = (snapshot.free_collateral - price * q.quantity).max(0.);
            }
            if q.market_id == market.market_id {
                match q.outcome {
                    Outcome::Yes => snapshot.pending_yes_qty += q.quantity,
                    Outcome::No => snapshot.pending_no_qty += q.quantity,
                }
            }
        }
        Ok(snapshot)
    }

    pub fn replay(&self, market_id: &str) -> Result<Vec<(TradeIntent, OrderUpdate)>> {
        self.assembly
            .state
            .active_records()
            .filter_map(|record| {
                let d = record.details.as_ref()?;
                if d.intent.market_id != market_id || terminal(record.status) {
                    return None;
                }
                Some(Ok((
                    d.intent.clone(),
                    OrderUpdate {
                        market_id: d.intent.market_id.clone(),
                        instrument_id: d.intent.instrument_id.clone(),
                        client_order_id: record.client_order_id.clone(),
                        status: if d.execution_evidence.accepted_source.is_none()
                            && matches!(
                                d.order_status,
                                pm_contracts::OrderEventStatus::Accepted
                                    | pm_contracts::OrderEventStatus::PartiallyFilled
                            ) {
                            pm_contracts::OrderEventStatus::Submitted
                        } else {
                            d.order_status
                        },
                        ts_event_ns: record.updated_at_ns,
                        ts_init_ns: record.updated_at_ns,
                        filled_quantity: match super::account::net_filled(d)
                            .and_then(super::account::units)
                        {
                            Ok(v) => v,
                            Err(e) => return Some(Err(e)),
                        },
                        fill_correction: None,
                        average_fill_price: None,
                        reason: String::new(),
                    },
                )))
            })
            .collect()
    }

    /// 兼容需要等候结果的调用方；生产热循环使用 start_submit。
    pub async fn submit(
        &mut self,
        intent: &TradeIntent,
        context: &MarketContext,
    ) -> Result<(String, Option<OrderUpdate>)> {
        let (id, immediate) = self.start_submit(intent, context)?;
        let mut result = immediate;
        let deadline = Instant::now() + Duration::from_secs(15);
        while !self.requests.is_empty() && Instant::now() < deadline {
            for update in self.poll_requests()? {
                if update.client_order_id == id {
                    result = Some(update);
                }
            }
            tokio::task::yield_now().await;
        }
        if let Some(update) = &result {
            if update.status == pm_contracts::OrderEventStatus::Denied
                && !matches!(
                    update.reason.as_str(),
                    "not_implemented" | "unsupported_combination"
                )
            {
                anyhow::bail!(match update.reason.as_str() {
                    "sell_exceeds_available_position" => "Predict sell exceeds available position",
                    "permission_missing_or_pending" =>
                        "Predict trading account approval missing or pending",
                    "insufficient_free_collateral" => "Predict insufficient free collateral",
                    _ => "Predict local submission denied",
                });
            }
        }
        if self.assembly.state.records().get(&id).is_some_and(|r| {
            r.status == super::execution_state::RecoveryStatus::Unknown
                && r.details.as_ref().is_some_and(|d| {
                    d.order_id.is_none() && d.execution_evidence.accepted_source.is_none()
                })
        }) {
            result = None;
        }
        Ok((id, result))
    }

    pub async fn cancel(&mut self, id: &str) -> Result<Option<OrderUpdate>> {
        self.start_cancel(id)?;
        let deadline = Instant::now() + Duration::from_secs(2);
        while !self.requests.is_empty() && Instant::now() < deadline {
            if let Some(update) = self.poll_requests()?.into_iter().find(|u| {
                u.client_order_id == id && u.status == pm_contracts::OrderEventStatus::Canceled
            }) {
                return Ok(Some(update));
            }
            tokio::task::yield_now().await;
        }
        Ok(None)
    }

    fn mark_cancel_pending(&mut self, id: &str) -> Result<()> {
        let Some(record) = self.assembly.state.records().get(id) else {
            anyhow::bail!("Predict cancel order missing")
        };
        if terminal(record.status) || record.details.as_ref().is_some_and(|d| d.pending_cancel) {
            return Ok(());
        }
        let mut next = record.clone();
        next.details
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("Predict cancel details missing"))?
            .pending_cancel = true;
        next.updated_at_ns = pm_market_data::time::now_ns();
        self.revision = self.revision.wrapping_add(1);
        self.assembly.state.append(&next)
    }

    pub async fn cancel_all(&mut self) -> Result<Vec<OrderUpdate>> {
        self.closing = true;
        self.preparing_quotes.clear();
        self.ladder = None;
        let result = self.cancel_all_inner().await;
        // 即使仍有未决订单或清理失败，也要保存最后一次撤单证据。
        self.assembly.state.flush_journal()?;
        result
    }

    async fn cancel_all_inner(&mut self) -> Result<Vec<OrderUpdate>> {
        if self.config.dry_run {
            return Ok(vec![]);
        }
        let mut ids: Vec<_> = self
            .assembly
            .state
            .active_records()
            .filter(|r| !terminal(r.status))
            .map(|r| r.client_order_id.clone())
            .collect();
        for id in &ids {
            self.mark_cancel_pending(id)?;
        }
        self.start_cancels(&ids)?;
        // 缺号时先按哈希查原单，未知或矛盾结果再由 poll 升级为账户对账。
        self.check_due_cancels();
        // 停机时 POST 可能尚未返回。先按哈希查单，保留接收最后一批订单号和重试撤单的时间。
        let grace = Duration::from_secs(3);
        let mut deadline = Instant::now() + super::rest::HTTP_TIMEOUT + grace;
        let mut updates = Vec::new();
        while Instant::now() < deadline {
            if self.pending_submit_batches == 0 {
                deadline = deadline.min(Instant::now() + grace);
            }
            // 挂单还在途中时，空的查单结果可能触发过早的全账户对账并中断清理。
            if self.pending_submit_batches == 0
                && (self.ready_recovery.is_some()
                    || self.cancel_backoff.values().any(|gate| {
                        matches!(
                            gate,
                            requests::CancelGate::Verifying { .. }
                                | requests::CancelGate::Checking
                                | requests::CancelGate::Reconcile(_)
                        )
                    }))
            {
                updates.extend(
                    self.poll()
                        .await
                        .context("Predict shutdown verification failed; journal retained")?,
                );
            } else {
                updates.extend(self.apply_stream_messages()?);
                updates.extend(self.poll_requests()?);
            }
            // 停机期间结算回滚也可能重新打开一笔原本已全额撮合的订单。
            ids.clear();
            ids.extend(
                self.assembly
                    .state
                    .active_records()
                    .filter(|r| !terminal(r.status))
                    .map(|r| r.client_order_id.clone()),
            );
            self.start_cancels(&ids)?;
            if ids.is_empty() && self.requests.is_empty() {
                break;
            }
            let interval = Duration::from_millis(10);
            if self.ready_recovery.is_some() {
                // 已到达的对账回报暂缓处理，避免 wait_for_activity 持续立即返回。
                tokio::time::sleep(interval).await;
            } else {
                let _ = tokio::time::timeout(interval, self.wait_for_activity()).await;
            }
        }
        ensure!(
            ids.is_empty() && self.pending_submit_batches == 0,
            "Predict shutdown has unresolved cancellations; journal retained"
        );
        Ok(updates)
    }

    pub async fn cancel_market(&mut self, market_id: &str) -> Result<Vec<OrderUpdate>> {
        self.preparing_quotes
            .retain(|_, q| q.market_id != market_id);
        let ids: Vec<_> = self
            .assembly
            .state
            .active_records()
            .filter(|r| {
                !terminal(r.status)
                    && r.details
                        .as_ref()
                        .is_some_and(|d| d.intent.market_id == market_id)
            })
            .map(|r| r.client_order_id.clone())
            .collect();
        self.start_cancels(&ids)?;
        Ok(Vec::new())
    }
}
