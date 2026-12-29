use super::super::{
    account::{Account, integer},
    account_stream::{AccountStreamMessage, WalletEvent},
    execution_state::RecoveryStatus,
    recovery::ReadRequest,
};
use super::*;
use alloy_primitives::Address;
use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

struct Remote {
    lookups: usize,
    limit_lookup: bool,
    account_reads: usize,
    rest_position: U256,
    chain_position: U256,
    payout: Option<(u64, u64)>,
    rebate: U256,
    collateral: U256,
    open: Vec<Value>,
    closed: BTreeMap<String, Value>,
    reorg: bool,
    pending: bool,
    failed: bool,
    external_visible: bool,
    matches: Option<Vec<Value>>,
    executed_after: Option<i64>,
    rpc_unavailable: bool,
    absent: bool,
}

struct Harness {
    remote: Arc<Mutex<Remote>>,
    block_reads: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Harness {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn harness(session: &mut Session, submitted: Value, success: Option<&Value>) -> Harness {
    if let Some(success) = success {
        session
            .apply_execution_event(&WalletEvent::parse(success.clone()).unwrap())
            .unwrap();
    }
    let net = integer("1298972972972972973").unwrap();
    let remote = Arc::new(Mutex::new(Remote {
        lookups: 0,
        limit_lookup: false,
        account_reads: 0,
        rest_position: net,
        chain_position: net,
        payout: None,
        rebate: U256::ZERO,
        collateral: integer("3749400000000000000").unwrap(),
        open: vec![],
        closed: BTreeMap::new(),
        reorg: false,
        pending: false,
        failed: false,
        external_visible: true,
        matches: None,
        executed_after: None,
        rpc_unavailable: false,
        absent: false,
    }));
    let blocks = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(AtomicUsize::new(0));
    let wallet = session.wallet.trading_account();
    let order = json!({"id":submitted["orderId"],"marketId":123,"amount":"1300000000000000000","amountFilled":"1300000000000000000","status":"FILLED",
        "order":{"hash":submitted["orderHash"],"maker":wallet,"signer":wallet,"tokenId":"123","side":0,"makerAmount":"1250600000000000000","takerAmount":"1300000000000000000"}});
    let matched = json!({"settlementId":submitted["settlementId"],"transactionHash":format!("0x{}","ee".repeat(32)),"priceExecuted":"962000000000000000",
        "taker":{"hash":submitted["orderHash"],"quoteType":"Bid","amount":"1300000000000000000","fee":{"amount":"1027027027027027","type":"SHARES"}},"makers":[]});
    let blocks_for_rpc = blocks.clone();
    let writes_for_rpc = writes.clone();
    let app = Router::new()
        .route("/v1/account", get(move |State(s):State<Arc<Mutex<Remote>>>| async move {
            s.lock().unwrap().account_reads+=1;
            Json(json!({"success":true,"data":{"address":wallet}}))
        }))
        .route("/v1/orders/remove", post(|State(s):State<Arc<Mutex<Remote>>>, Json(v):Json<Value>| async move {
            let noop = s.lock().unwrap().closed.values().any(|o| o["status"] == "OPEN");
            let mut result = json!({"success":true,"removed":[],"noop":[],"rejected":[]});
            result[if noop { "noop" } else { "removed" }] = v["data"]["ids"].clone();
            Json(result)
        }))
        .route("/v1/orders", get(|State(s):State<Arc<Mutex<Remote>>>| async move { Json(json!({"success":true,"data":s.lock().unwrap().open})) }).post(|Json(v):Json<Value>| async move {
            (axum::http::StatusCode::CREATED,Json(json!({"success":true,"data":{"code":"OK","orderId":v["data"]["order"]["salt"],"orderHash":v["data"]["order"]["hash"]}})))
        }))
        .route("/v1/orders/{hash}", get(move |Path(hash):Path<String>,State(s):State<Arc<Mutex<Remote>>>| {let order=order.clone();async move {
            let mut s=s.lock().unwrap();
            s.lookups+=1;
            if s.limit_lookup {
                return (axum::http::StatusCode::TOO_MANY_REQUESTS,Json(json!({"success":false,"error":"too_many_requests"})));
            }
            let data=if s.absent {None} else {s.closed.get(&hash).cloned().or_else(|| (order["order"]["hash"].as_str()==Some(&hash)).then_some(order))};
            if let Some(data)=data {(axum::http::StatusCode::OK,Json(json!({"success":true,"data":data})))}
            else {(axum::http::StatusCode::NOT_FOUND,Json(json!({"success":false,"error":"not_found"})))} }}))
        .route("/v1/positions", get(|State(s):State<Arc<Mutex<Remote>>>| async move {
            let s=s.lock().unwrap();
            let amount=s.rest_position;
            let mut rows=if amount.is_zero(){vec![]}else{vec![json!({"id":"p","market":{"id":123},"outcome":{"onChainId":"123"},"amount":amount.to_string()})]};
            if !s.rebate.is_zero() && s.payout.is_none() {
                rows.push(json!({"id":"rebate","market":{"id":123},"outcome":{"onChainId":"456"},"amount":s.rebate.to_string()}));
            }
            Json(json!({"success":true,"data":rows})) }))
        .route("/v1/markets/123", get(|State(s): State<Arc<Mutex<Remote>>>| async move {
            let mut market = json!({"id":123,"tradingStatus":"OPEN","feeRateBps":200,"decimalPrecision":2,"isNegRisk":false,"isYieldBearing":false,"outcomes":[{"indexSet":1,"onChainId":"123"},{"indexSet":2,"onChainId":"456"}]});
            let s=s.lock().unwrap();
            if s.payout.is_some() {
                market["status"] = "RESOLVED".into();
                market["tradingStatus"] = "CLOSED".into();
                market["conditionId"] = format!("0x{}", "45".repeat(32)).into();
                let index=usize::from(!s.rebate.is_zero());
                market["outcomes"][index] = json!({"indexSet":index+1,"onChainId":if index==0 {"123"}else{"456"},"status":"LOST","settlementStatus":"LOST","payoutPerShare":0.0});
            }
            Json(json!({"success":true,"data":market}))
        }))
        .route("/v1/orders/matches", get(move |State(s):State<Arc<Mutex<Remote>>>, axum::extract::Query(q):axum::extract::Query<BTreeMap<String,String>>| {let row=matched.clone();async move{
            let mut s=s.lock().unwrap();
            s.executed_after=q.get("executedAfter").map(|v|v.parse().unwrap());
            let mut rows=s.matches.clone().unwrap_or_else(||vec![row]);
            if s.external_visible {
                for order in s.open.iter().chain(s.closed.values()).filter(|o|o["id"]=="external") {
                    let amount=integer(order["amountFilled"].as_str().unwrap()).unwrap();
                    let first=amount.min(integer("3000000000000000000").unwrap());
                    for (suffix,quantity) in [("first",first),("second",amount-first)] {
                        if quantity.is_zero(){continue;}
                        rows.push(json!({"settlementId":format!("external-{suffix}"),"transactionHash":format!("0x{}","dd".repeat(32)),"priceExecuted":"400000000000000000",
                            "taker":{"hash":order["order"]["hash"],"quoteType":"Bid","amount":quantity.to_string(),"fee":{"amount":"0","type":"SHARES"}},"makers":[]}));
                    }
                }
            }
            Json(json!({"success":true,"data":rows}))}}))
        .route("/rpc",post(move |State(s):State<Arc<Mutex<Remote>>>,Json(v):Json<Value>| {
            let blocks=blocks_for_rpc.clone();let writes=writes_for_rpc.clone();async move {
            let s=s.lock().unwrap();
            if s.rpc_unavailable { return (axum::http::StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error":"offline"}))); }
            let result=match v["method"].as_str().unwrap() {
                "eth_chainId"=>json!("0x38"),"eth_blockNumber"=>json!("0x12"),
                "eth_getBlockByNumber"=> {let n=blocks.fetch_add(1,Ordering::SeqCst);json!({"number":v["params"][0],"hash":format!("0x{}",if s.reorg&&n>0{"bb"}else{"aa"}.repeat(32))})},
                "eth_getTransactionReceipt"=>if s.pending {Value::Null}else{json!({"transactionHash":v["params"][0],"status":if s.failed { "0x0" } else { "0x1" },"blockNumber":"0x10","blockHash":format!("0x{}","aa".repeat(32))})},
                "eth_call"=> {
                    let data=v["params"][0]["data"].as_str().unwrap();
                if data.starts_with("0x00fdd58e") && data.ends_with(&format!("{:064x}", 789)) {
                    assert_eq!(v["params"][0]["to"], json!(alloy_primitives::Address::repeat_byte(0x34)));
                    assert_eq!(v["params"][1], "0x11");
                    return (axum::http::StatusCode::OK, Json(json!({"jsonrpc":"2.0","id":1,"result":format!("0x{:064x}",0)})));
                }
                if data.starts_with("0x4e1273f4") {
                    assert_ne!(v["params"][0]["to"], json!(alloy_primitives::Address::repeat_byte(0x34)));
                    assert_eq!(v["params"][1], "0x11");
                    // 此回归用例中持有交易份额 123 和返佣份额 456，分组不依赖哈希遍历顺序。
                    let first = U256::from(123);
                    let rebate = U256::from(456);
                    let ids = if data.ends_with(&format!("{rebate:064x}")) { [first, rebate] } else { [rebate, first] };
                    let encoded = pm_nautilus::venue::predict::chain::outcome_balances_data(wallet, &ids);
                    assert_eq!(data, alloy_primitives::hex::encode_prefixed(encoded));
                    let [a, b] = ids.map(|id| if id == rebate { s.rebate } else { s.chain_position });
                    let result = format!("0x{:064x}{:064x}{a:064x}{b:064x}", 32, 2);
                    return (axum::http::StatusCode::OK, Json(json!({"jsonrpc":"2.0","id":1,"result":result})));
                }
                if data.starts_with("0xdd34de67") || data.starts_with("0x0504c814") {
                    assert_eq!(v["params"][1], "0x11");
                    let (denominator,numerator)=s.payout.unwrap();
                    let value = if data.starts_with("0xdd34de67") {
                        assert_eq!(data,format!("0xdd34de67{}", "45".repeat(32)));
                        denominator
                    } else {
                        assert_eq!(data,format!("0x0504c814{}{:064x}", "45".repeat(32), usize::from(!s.rebate.is_zero())));
                        numerator
                    };
                    return (axum::http::StatusCode::OK,Json(json!({"jsonrpc":"2.0","id":1,"result":format!("0x{value:064x}")})));
                }
                    assert!(data.contains(&wallet.to_string().trim_start_matches("0x").to_ascii_lowercase()));
                    let balance=if data.starts_with("0xe985e9c5") {U256::from(1)} else if data.starts_with("0xdd62ed3e") {U256::MAX} else if data.starts_with("0x00fdd58e") { assert_ne!(v["params"][1],"latest");if !s.rebate.is_zero() && data.ends_with(&format!("{:064x}",456)){s.rebate}else{s.chain_position} }else{s.collateral};
                    json!(format!("0x{balance:064x}"))
                },
                _=>{writes.fetch_add(1,Ordering::SeqCst);panic!("recovery must not broadcast")},
            };(axum::http::StatusCode::OK, Json(json!({"jsonrpc":"2.0","id":1,"result":result})))
        }})).with_state(remote.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    session.rest = PredictRest::mock(base.clone());
    session.rpc = PredictRpc::mock(format!("{base}/rpc"), 56);
    Harness {
        remote,
        block_reads: blocks,
        writes,
        task,
    }
}

fn context() -> MarketContext {
    serde_json::from_value(json!({"market_id":"123","symbol":"fixture","yes_instrument_id":"yes","no_instrument_id":"no","start_ns":1,"expiry_ns":i64::MAX,"strike":1.0})).unwrap()
}

async fn settled_session() -> (Session, tempfile::TempDir, Value) {
    let (mut session, dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    {
        let mut remote = h.remote.lock().unwrap();
        remote.rest_position = U256::ZERO;
        remote.payout = Some((1, 0));
    }
    session.refresh().await.unwrap();
    assert!(session.account.ready);
    assert_eq!(session.account.positions["123"], U256::ZERO);
    assert_eq!(h.writes.load(Ordering::SeqCst), 0);
    (session, dir, success)
}

#[tokio::test]
async fn online_history_keeps_the_window_and_restores_before_applying_late_events() {
    use super::super::account::history::HOT_WINDOW_NS;
    let (mut session, dir, success) = settled_session().await;
    let baseline = dir.path().join("predict-account-baseline.json");
    let read = || serde_json::from_slice::<Value>(&std::fs::read(&baseline).unwrap()).unwrap();
    let record = session.assembly.state.records()["c-1"].clone();
    session.account.updated_at_ns = record.updated_at_ns + HOT_WINDOW_NS;
    session.finish_refresh(vec![]).unwrap();
    assert!(read()["orders"]["c-1"].is_object());
    assert!(session.ledgers.contains_key("123"));

    session.account.updated_at_ns += 1;
    session.finish_refresh(vec![]).unwrap();
    let hot = read();
    assert_eq!(hot["schema_version"], 4);
    assert_eq!(hot["orders"], json!({}));
    assert_eq!(hot["history"]["orders"], 1);
    assert_eq!(session.assembly.state.permission_records().count(), 1);
    assert!(!session.ledgers.contains_key("123"));
    assert_eq!(
        session
            .assembly
            .state
            .record_by_hash(record.order_hash.as_ref().unwrap()),
        Some(&record)
    );
    session.finish_refresh(vec![]).unwrap();
    assert_eq!(read()["history"], hot["history"]);
    assert!(!session.ledgers.contains_key("123"));
    let cash = session.account.collateral;
    let mut restored = Account::default();
    restored.restore_baseline(&session.assembly.state).unwrap();
    assert_eq!(restored.collateral, cash);
    assert!(restored.positions.values().all(U256::is_zero));
    assert_eq!(restored.token_contracts, session.account.token_contracts);
    assert_eq!(
        restored
            .last_inventory_adjustment
            .unwrap()
            .covered_settlements,
        session
            .account
            .last_inventory_adjustment
            .as_ref()
            .unwrap()
            .covered_settlements
    );
    assert!(
        session
            .apply_execution_event(&WalletEvent::parse(success).unwrap())
            .unwrap()
            .is_none()
    );
    assert_eq!(session.account.collateral, cash);
    assert!(session.account.positions.values().all(U256::is_zero));
    assert!(!session.ledgers.contains_key("123"));
}

#[tokio::test]
async fn online_history_conflicting_terminal_reopens_verification_without_rebooking() {
    use super::super::account::history::HOT_WINDOW_NS;
    let (mut session, _dir, mut success) = settled_session().await;
    session.account.updated_at_ns += HOT_WINDOW_NS + 1;
    session.finish_refresh(vec![]).unwrap();
    assert!(session.assembly.state.archived_markets.contains_key("123"));
    let cash = session.account.collateral;
    success["type"] = "orderTransactionFailed".into();
    let conflict = WalletEvent::parse(success).unwrap();
    session.apply_execution_event(&conflict).unwrap().unwrap();
    let state = &session.assembly.state;
    assert!(!state.archived_markets.contains_key("123"));
    assert!(state.market_needs_verification("123"));
    assert_eq!(session.account.collateral, cash);
    assert!(session.account.positions.values().all(U256::is_zero));
    let mut restored = Account::default();
    restored.restore_baseline(state).unwrap();
    assert_eq!(restored.collateral, cash);
    assert!(restored.positions.values().all(U256::is_zero));
    assert!(
        session
            .account
            .archive_candidates(state)
            .unwrap()
            .archive
            .is_empty()
    );
}

#[tokio::test]
async fn online_history_blocks_unresolved_orders_positions_and_incomplete_evidence() {
    use super::super::account::history::HOT_WINDOW_NS;
    let (mut session, _dir, _) = settled_session().await;
    let state = &mut session.assembly.state;
    let order = state.records()["c-1"].clone();
    let account = &mut session.account;
    account.updated_at_ns += HOT_WINDOW_NS + 1;
    assert!(
        account
            .archive_candidates(state)
            .unwrap()
            .archive
            .contains_key("123")
    );
    account.positions.insert("123".into(), U256::from(1));
    assert!(
        account
            .archive_candidates(state)
            .unwrap()
            .archive
            .is_empty()
    );
    account.positions.clear();
    account
        .unresolved_orders
        .insert(order.order_hash.clone().unwrap(), 1);
    assert!(
        account
            .archive_candidates(state)
            .unwrap()
            .archive
            .is_empty()
    );
    account.unresolved_orders.clear();
    let proof = account.last_inventory_adjustment.take().unwrap();
    assert!(
        account
            .archive_candidates(state)
            .unwrap()
            .archive
            .is_empty()
    );
    account.last_inventory_adjustment = Some(proof.clone());
    Arc::make_mut(account.last_inventory_adjustment.as_mut().unwrap())
        .covered_settlements
        .clear();
    assert!(
        account
            .archive_candidates(state)
            .unwrap()
            .archive
            .is_empty()
    );
    account.last_inventory_adjustment = Some(proof);
    for blocker in 0..4 {
        let mut pending = order.clone();
        let details = pending.details.as_mut().unwrap();
        match blocker {
            0 => pending.status = RecoveryStatus::Unknown,
            1 => details.pending_cancel = true,
            2 => details.verification_required = Some("disputed".into()),
            _ => {
                let e = details.settlements.values_mut().next().unwrap();
                e.phase = super::super::settlement::Phase::Provisional;
                e.estimated_fee = e.actual_fee;
                e.evidence.verified = None;
            }
        }
        state.append(&pending).unwrap();
        assert!(
            account
                .archive_candidates(state)
                .unwrap()
                .archive
                .is_empty()
        );
    }
    state.append(&order).unwrap();
    assert!(
        account
            .archive_candidates(state)
            .unwrap()
            .archive
            .contains_key("123")
    );
    let mut recent = order;
    recent.client_order_id = "c-2".into();
    recent.order_hash = Some(format!("0x{}", "22".repeat(32)));
    recent.updated_at_ns = account.updated_at_ns;
    recent.status = RecoveryStatus::Canceled;
    let d = recent.details.as_mut().unwrap();
    d.settlements.clear();
    d.applied_settlement_ids.clear();
    d.filled_wei = "0".into();
    d.net_filled_wei = "0".into();
    d.order_status = pm_contracts::OrderEventStatus::Canceled;
    state.append(&recent).unwrap();
    assert!(
        account
            .archive_candidates(state)
            .unwrap()
            .archive
            .is_empty()
    );
}

#[tokio::test]
async fn online_history_old_checkpoint_replays_late_fill_exactly_once_across_restarts() {
    use super::super::{account::history::HOT_WINDOW_NS, execution_state::PredictExecutionState};
    let (mut session, dir, mut success) = settled_session().await;
    let mut old = session.assembly.state.records()["c-1"].clone();
    old.status = RecoveryStatus::Canceled;
    let d = old.details.as_mut().unwrap();
    d.order_status = pm_contracts::OrderEventStatus::Canceled;
    d.intent.quantity *= 2.;
    d.maker_amount = "2501200000000000000".into();
    d.taker_amount = "2600000000000000000".into();
    session.assembly.state.append(&old).unwrap();
    session
        .assembly
        .state
        .start_journal_sync(Duration::from_millis(2))
        .unwrap();
    session.account.updated_at_ns += HOT_WINDOW_NS + 1;
    session.finish_refresh(vec![]).unwrap();
    assert!(session.assembly.state.archived_markets.contains_key("123"));
    let before = session.account.collateral;
    success["settlementId"] = "late-confirmation".into();
    let event = WalletEvent::parse(success).unwrap();
    let update = session.apply_execution_event(&event).unwrap().unwrap();
    assert_eq!(update.client_order_id, "c-1");
    assert!(session.assembly.state.archived_markets.is_empty());
    assert!(session.ledgers["123"].orders().contains_key("c-1"));
    assert!(session.apply_execution_event(&event).unwrap().is_none());
    let cash = before - integer("1250600000000000000").unwrap();
    let shares = integer("1298972972972972973").unwrap();
    assert_eq!(session.account.collateral, cash);
    assert_eq!(session.account.positions["123"], shares);
    // 日志已落盘，仍引用第二笔成交前的历史槽。
    drop(session);
    let identity =
        serde_json::from_slice(&std::fs::read(dir.path().join("predict-execution.json")).unwrap())
            .unwrap();
    for _ in 0..2 {
        let mut state = PredictExecutionState::open(dir.path(), &identity).unwrap();
        let mut restored = Account::default();
        restored.restore_baseline(&state).unwrap();
        assert_eq!(restored.collateral, cash);
        assert_eq!(restored.positions["123"], shares);
        state.save_account_baseline(&restored).unwrap();
    }
}

#[tokio::test]
async fn online_history_background_failure_blocks_new_risk_and_preserves_checkpoint() {
    use super::super::account::history::HOT_WINDOW_NS;
    let (mut session, dir, _) = settled_session().await;
    session.account.updated_at_ns += HOT_WINDOW_NS + 1;
    let path = dir.path().join("predict-account-baseline.json");
    let prior = std::fs::read(&path).unwrap();
    session
        .assembly
        .state
        .start_journal_sync(Duration::from_millis(2))
        .unwrap();
    std::fs::create_dir(path.with_extension("pending")).unwrap();
    session.finish_refresh(vec![]).unwrap();
    let state = &mut session.assembly.state;
    assert!(state.flush_journal().is_err());
    assert!(state.check_journal().is_err());
    assert!(state.save_account_baseline(&session.account).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), prior);
    let mut restored = Account::default();
    restored.restore_baseline(state).unwrap();
    assert_eq!(restored.collateral, session.account.collateral);
    state.ensure_account_baseline(&session.account).unwrap();

    // 模拟已派发但缺少交易所单号的请求，仍要按哈希补查终态、保存撤单证据。
    let (another, _dir, submitted, _) = tests::capture_fixture();
    let mut pending = another.assembly.state.records()["c-1"].clone();
    let hash = format!("0x{}", "cd".repeat(32));
    pending.order_hash = Some(hash.clone());
    pending.client_order_id = "inflight".into();
    pending.status = RecoveryStatus::Unknown;
    let d = pending.details.as_mut().unwrap();
    d.order_id = None;
    d.order_status = pm_contracts::OrderEventStatus::Submitted;
    assert!(state.reserve(&pending).is_err());
    state.append(&pending).unwrap();
    let h = harness(&mut session, submitted, None).await;
    let wallet = session.wallet.trading_account();
    h.remote.lock().unwrap().closed.insert(hash.clone(),json!({
        "id":"cancelled","marketId":123,"amount":"1300000000000000000","amountFilled":"0","status":"CANCELLED",
        "order":{"hash":hash,"maker":wallet,"signer":wallet,"tokenId":"123","side":0,
                 "makerAmount":"1250600000000000000","takerAmount":"1300000000000000000"}
    }));
    assert!(session.cancel_all().await.is_err());
    assert!(h.remote.lock().unwrap().lookups > 0);
    assert_eq!(
        session.assembly.state.records()["inflight"].status,
        RecoveryStatus::Canceled
    );
    assert!(session.assembly.state.check_journal().is_err());
}

#[tokio::test]
async fn online_history_shutdown_waits_for_publication_before_unlocking() {
    use super::super::{account::history::HOT_WINDOW_NS, execution_state::PredictExecutionState};
    let (mut session, dir, _) = settled_session().await;
    session
        .assembly
        .state
        .start_journal_sync(Duration::from_millis(2))
        .unwrap();
    session.account.updated_at_ns += HOT_WINDOW_NS + 1;
    session.finish_refresh(vec![]).unwrap();
    let cash = session.account.collateral;
    drop(session);
    let identity =
        serde_json::from_slice(&std::fs::read(dir.path().join("predict-execution.json")).unwrap())
            .unwrap();
    let state = PredictExecutionState::open(dir.path(), &identity).unwrap();
    let mut restored = Account::default();
    restored.restore_baseline(&state).unwrap();
    assert_eq!(restored.collateral, cash);
    let hot: Value = serde_json::from_slice(
        &std::fs::read(dir.path().join("predict-account-baseline.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(hot["history"]["orders"], 1);
}

#[tokio::test]
async fn online_history_same_markets_recheck_inventory_and_changed_records() {
    use super::super::account::history::HOT_WINDOW_NS;
    let (mut session, dir, _) = settled_session().await;
    session.account.updated_at_ns += HOT_WINDOW_NS + 1;
    let digest = || {
        let bytes = std::fs::read(dir.path().join("predict-account-baseline.json")).unwrap();
        let hot: Value = serde_json::from_slice(&bytes).unwrap();
        hot["history"]["sha256"].as_str().unwrap().to_owned()
    };
    session.finish_refresh(vec![]).unwrap();
    let first = digest();
    let saved = session.account.clone();
    Arc::make_mut(session.account.last_inventory_adjustment.as_mut().unwrap()).reason =
        "rechecked".into();
    session.finish_refresh(vec![]).unwrap();
    let second = digest();
    assert_ne!(first, second);
    assert_ne!(saved.last_inventory_adjustment.unwrap().reason, "rechecked");
    let mut record = session.assembly.state.records()["c-1"].clone();
    let entry = record
        .details
        .as_mut()
        .unwrap()
        .settlements
        .values_mut()
        .next()
        .unwrap();
    entry.revision += 1;
    session.assembly.state.append(&record).unwrap();
    session.finish_refresh(vec![]).unwrap();
    assert_ne!(digest(), second);
    let mut restored = Account::default();
    restored.restore_baseline(&session.assembly.state).unwrap();
    assert_eq!(
        restored.last_inventory_adjustment.unwrap().reason,
        "rechecked"
    );
    assert_eq!(restored.collateral, session.account.collateral);
    assert!(restored.positions.values().all(U256::is_zero));
}

#[tokio::test]
async fn online_history_interrupted_publish_and_corruption_fail_closed() {
    use super::super::account::history::{FILES, HOT_WINDOW_NS};
    let (mut session, dir, _) = settled_session().await;
    session.account.updated_at_ns += HOT_WINDOW_NS + 1;
    session.finish_refresh(vec![]).unwrap();
    let state = &mut session.assembly.state;
    let hot = dir.path().join("predict-account-baseline.json");
    let old = std::fs::read(&hot).unwrap();
    let [a, b] = FILES.map(|file| dir.path().join(file));
    assert!(a.exists() && !b.exists());
    let pending = hot.with_extension("pending");
    std::fs::create_dir(&pending).unwrap();
    session
        .account
        .register_token_contract("789".into(), Address::ZERO);
    assert!(state.save_account_baseline(&session.account).is_err());
    assert!(b.exists());
    assert_eq!(std::fs::read(&hot).unwrap(), old);
    std::fs::write(&b, b"unpublished").unwrap();
    let mut restored = Account::default();
    restored.restore_baseline(state).unwrap();
    assert!(!restored.token_contracts.contains_key("789"));
    std::fs::remove_dir(pending).unwrap();
    state.save_account_baseline(&session.account).unwrap();
    std::fs::write(&a, b"obsolete").unwrap();
    restored.restore_baseline(state).unwrap();
    assert!(restored.token_contracts.contains_key("789"));

    let mut bytes = std::fs::read(&b).unwrap();
    let time = b.metadata().unwrap().modified().unwrap();
    bytes[0] = b'!';
    std::fs::write(&b, bytes).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&b)
        .unwrap()
        .set_modified(time)
        .unwrap();
    assert!(state.save_account_baseline(&session.account).is_err());
    assert!(restored.restore_baseline(state).is_err());
    std::fs::remove_file(&b).unwrap();
    assert!(state.ensure_account_baseline(&session.account).is_err());
    assert!(restored.restore_baseline(state).is_err());
}

#[tokio::test]
async fn resolved_residual_requires_zero_payout_in_the_same_confirmed_block() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    let amount = session.account.positions["123"];
    h.remote.lock().unwrap().rest_position = U256::ZERO;
    for payout in [None, Some((0, 0)), Some((1, 1))] {
        h.remote.lock().unwrap().payout = payout;
        session.refresh().await.unwrap();
        assert!(!session.account.ready);
        assert_eq!(session.account.positions["123"], amount);
    }
    h.remote.lock().unwrap().payout = Some((1, 0));
    session.refresh().await.unwrap();
    assert!(session.account.ready);
    assert_eq!(session.account.positions["123"], U256::ZERO);
    let mut restored = Account::default();
    restored.restore_baseline(&session.assembly.state).unwrap();
    assert_eq!(
        restored.positions.get("123").copied().unwrap_or_default(),
        U256::ZERO
    );
    assert_eq!(
        restored
            .last_inventory_adjustment
            .as_ref()
            .unwrap()
            .zero_payout_balances["123"],
        amount
    );
    assert_eq!(h.writes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn untraded_rebate_can_only_be_hidden_after_proving_its_own_zero_payout() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    let amount = integer("25000000000000000").unwrap();
    h.remote.lock().unwrap().rebate = amount;
    session.refresh().await.unwrap();
    assert_eq!(session.account.positions["456"], amount);
    assert!(session.account.ready);
    assert!(
        !session
            .assembly
            .state
            .market_tokens
            .values()
            .flatten()
            .flatten()
            .any(|x| x == "456")
    );
    let mut old = Account::default();
    old.restore_baseline(&session.assembly.state).unwrap();
    assert_eq!(
        old.last_inventory_adjustment.unwrap().position_markets["456"],
        123
    );
    // 模拟尚未持久化市场映射的旧版实盘基线。
    Arc::make_mut(session.account.last_inventory_adjustment.as_mut().unwrap())
        .position_markets
        .clear();
    {
        let mut r = h.remote.lock().unwrap();
        r.rest_position = U256::ZERO;
        r.chain_position = U256::ZERO;
        r.payout = Some((1, 1));
    }
    session.refresh().await.unwrap();
    assert!(!session.account.ready);
    assert_eq!(session.account.positions["456"], amount);
    h.remote.lock().unwrap().payout = Some((1, 0));
    session.refresh().await.unwrap();
    assert!(session.account.ready);
    assert_eq!(session.account.positions["456"], U256::ZERO);
    let mut restored = Account::default();
    restored.restore_baseline(&session.assembly.state).unwrap();
    assert_eq!(
        restored
            .last_inventory_adjustment
            .unwrap()
            .zero_payout_balances["456"],
        amount
    );
    assert_eq!(h.writes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn external_inventory_is_proven_persisted_and_never_changes_order_filled() {
    let (mut session, dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    let filled = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap()
        .net_filled_wei
        .clone();
    let initial = session.account.positions["123"];
    {
        h.remote.lock().unwrap().rest_position = U256::ZERO;
    }
    session.refresh().await.unwrap();
    assert_eq!(session.account.positions["123"], initial);
    assert!(!session.account.ready);
    for target in [
        integer("2000000000000000000").unwrap(),
        U256::ZERO,
        integer("2000000000000000000").unwrap(),
    ] {
        {
            let mut r = h.remote.lock().unwrap();
            r.rest_position = target;
            r.chain_position = target;
        }
        assert!(session.refresh().await.unwrap().is_empty());
        assert_eq!(session.account.positions["123"], target);
        assert_eq!(
            session.ledgers["123"].snapshot(1).yes_position_qty,
            super::super::account::units(target).unwrap()
        );
        assert_eq!(
            session.assembly.state.records()["c-1"]
                .details
                .as_ref()
                .unwrap()
                .net_filled_wei,
            filled
        );
        assert!(session.account.ready);
        let mut restored = Account::default();
        restored.restore_baseline(&session.assembly.state).unwrap();
        assert_eq!(
            restored.positions.get("123").copied().unwrap_or_default(),
            target
        );
    }
    let before: Value = serde_json::from_slice(
        &std::fs::read(dir.path().join("predict-account-baseline.json")).unwrap(),
    )
    .unwrap();
    session.refresh().await.unwrap();
    let after: Value = serde_json::from_slice(
        &std::fs::read(dir.path().join("predict-account-baseline.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(before["inventory_sequence"], after["inventory_sequence"]);
    assert_eq!(after["inventory_sequence"], 3);
    assert_eq!(h.writes.load(Ordering::SeqCst), 0);
    {
        h.remote.lock().unwrap().collateral = integer("4000000000000000000").unwrap();
    }
    session.refresh().await.unwrap();
    assert_eq!(
        session.account.collateral,
        integer("4000000000000000000").unwrap()
    );
}

#[test]
fn external_orders_in_other_markets_reserve_cash_without_polluting_current_pending() {
    let (mut session, _dir, _submitted, _) = tests::capture_fixture();
    let wallet = session.wallet.trading_account();
    let mut external = external_order(wallet, "0");
    external["marketId"] = 999.into();
    external["order"]["tokenId"] = "789".into();
    external["amount"] = "1000000000000000000".into();
    external["order"]["makerAmount"] = "400000000000000000".into();
    external["order"]["takerAmount"] = "1000000000000000000".into();
    let external = super::super::rest::RemoteOrder::parse(external).unwrap();
    session
        .account
        .orders
        .insert(external.hash().into(), external);
    session
        .account
        .recompute_available(&session.assembly.state)
        .unwrap();
    let snapshot = session
        .account
        .snapshot(
            &context(),
            [U256::from(123), U256::from(456)],
            &session.assembly.state,
            pm_market_data::time::now_ns(),
        )
        .unwrap();
    assert_eq!(snapshot.pending_yes_qty, 1.3);
    assert_eq!(snapshot.pending_reduce_yes_qty, 0.0);
    assert!((snapshot.free_collateral - 3.3494).abs() < 1e-10);
}

#[test]
fn cached_baseline_rechecks_disk_and_rebuilds_missing_file() {
    let (mut session, dir, _, _) = tests::capture_fixture();
    let path = dir.path().join("predict-account-baseline.json");
    let state = &mut session.assembly.state;
    state.save_account_baseline(&session.account).unwrap();
    let valid = std::fs::read(&path).unwrap();
    state.ensure_account_baseline(&session.account).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), valid);

    let mut corrupt = valid.clone();
    corrupt[0] = b'!';
    std::fs::write(&path, &corrupt).unwrap();
    for _ in 0..2 {
        assert!(state.ensure_account_baseline(&session.account).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), corrupt);
    }
    let mut changed = valid.clone();
    changed.push(b'\n');
    std::fs::write(&path, &changed).unwrap();
    state.ensure_account_baseline(&session.account).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), changed);
    std::fs::remove_file(&path).unwrap();
    state.ensure_account_baseline(&session.account).unwrap();
    assert!(state.load_account_baseline().unwrap().is_some());
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(state.ensure_account_baseline(&session.account).is_err());
}

#[test]
fn upgrading_v1_baseline_preserves_backup_and_requires_chain_verification() {
    let (mut session, dir, submitted, _) = tests::capture_fixture();
    session
        .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
        .unwrap();
    session
        .assembly
        .state
        .save_account_baseline(&session.account)
        .unwrap();
    let path = dir.path().join("predict-account-baseline.json");
    let mut old: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    old.as_object_mut().unwrap().retain(|key, _| {
        [
            "schema_version",
            "timestamp_ns",
            "positions",
            "collateral",
            "orders",
        ]
        .contains(&key.as_str())
    });
    old["schema_version"] = 1.into();
    let bytes = serde_json::to_vec(&old).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let mut restored = Account::default();
    restored.restore_baseline(&session.assembly.state).unwrap();
    assert!(!restored.baseline_verified);
    assert!(!restored.ready);
    session
        .assembly
        .state
        .save_account_baseline(&restored)
        .unwrap();
    assert_eq!(
        std::fs::read(dir.path().join("predict-account-baseline.v1.bak")).unwrap(),
        bytes
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(saved["schema_version"], 3);
}

#[tokio::test]
async fn reorg_pending_and_failed_persistence_do_not_publish_external_inventory() {
    let (mut session, dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    let initial = session.account.positions["123"];
    {
        let mut r = h.remote.lock().unwrap();
        r.rest_position = integer("2000000000000000000").unwrap();
        r.chain_position = r.rest_position;
        r.pending = true;
    }
    session.refresh().await.unwrap();
    assert_eq!(session.account.positions["123"], initial);
    assert!(!session.account.ready);
    {
        let mut r = h.remote.lock().unwrap();
        r.pending = false;
        r.reorg = true;
    }
    h.block_reads.store(0, Ordering::SeqCst);
    session.refresh().await.unwrap();
    assert_eq!(session.account.positions["123"], initial);
    {
        h.remote.lock().unwrap().reorg = false;
    }
    let data = ReadRequest::new(&session.account, &session.assembly.state)
        .unwrap()
        .read(
            session.rest.clone(),
            session.rpc.clone(),
            session.wallet.trading_account(),
        )
        .await
        .unwrap();
    assert!(data.proof.is_some());
    std::fs::create_dir(dir.path().join("predict-account-baseline.pending")).unwrap();
    assert!(
        session
            .account
            .apply_refresh(
                data,
                session.wallet.trading_account(),
                &mut session.assembly.state,
                pm_market_data::time::now_ns()
            )
            .is_err()
    );
    assert_eq!(session.account.positions["123"], initial);
    std::fs::remove_dir(dir.path().join("predict-account-baseline.pending")).unwrap();
    session.refresh().await.unwrap();
    assert!(session.account.ready);
}

async fn cancel_harness(session: &mut Session, submitted: &Value, status: &str) -> Harness {
    let h = harness(session, submitted.clone(), None).await;
    let wallet = session.wallet.trading_account();
    {
        let mut r = h.remote.lock().unwrap();
        r.rest_position = U256::ZERO;
        r.chain_position = U256::ZERO;
        r.collateral = session.account.collateral;
        r.matches = Some(vec![]);
        r.closed.insert(submitted["orderHash"].as_str().unwrap().to_ascii_lowercase(), json!({
            "id":submitted["orderId"],"marketId":123,"amount":"1300000000000000000","amountFilled":"0","status":status,
            "order":{"hash":submitted["orderHash"],"maker":wallet,"signer":wallet,"tokenId":"123","side":0,
            "makerAmount":"1250600000000000000","takerAmount":"1300000000000000000"}
        }));
    }
    session.cancel_policy.cancel_retry_interval_ms = 1;
    session.start_cancel("c-1").unwrap();
    session.wait_for_activity().await;
    session.poll_requests().unwrap();
    h
}

#[tokio::test]
async fn stream_recovery_skips_empty_cancels_but_checks_active_and_reappearing_orders() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    let h = cancel_harness(&mut session, &submitted, "CANCELLED").await;
    session.account.freeze();
    session.refresh().await.unwrap();
    assert_eq!(h.remote.lock().unwrap().lookups, 1);
    assert_eq!(
        session.assembly.state.records()["c-1"].status,
        RecoveryStatus::Canceled
    );

    // 重连期间没有成交证据，无需对每笔已撤的零成交单再发一次 GET。
    session.account.freeze();
    session.refresh().await.unwrap();
    assert_eq!(h.remote.lock().unwrap().lookups, 1);

    assert_eq!(session.assembly.state.account_records().count(), 0);
    let baseline = serde_json::to_value(
        session
            .account
            .baseline(&session.assembly.state, false)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(baseline["orders"], json!({}));
    let mut restored = Account::default();
    restored.restore_baseline(&session.assembly.state).unwrap();
    assert_eq!(restored.collateral, session.account.collateral);
    assert_eq!(restored.positions, session.account.positions);

    // 即使订单已撤，迟到的成交仍应触发按哈希复核。
    h.remote.lock().unwrap().matches = None;
    let data = ReadRequest::new(&session.account, &session.assembly.state)
        .unwrap()
        .read(
            session.rest.clone(),
            session.rpc.clone(),
            session.wallet.trading_account(),
        )
        .await
        .unwrap();
    assert_eq!(h.remote.lock().unwrap().lookups, 2);
    assert!(
        data.remote
            .contains_key(submitted["orderHash"].as_str().unwrap())
    );

    {
        let mut r = h.remote.lock().unwrap();
        r.closed.clear();
        r.rest_position = integer("1298972972972972973").unwrap();
        r.chain_position = r.rest_position;
        r.collateral = integer("3749400000000000000").unwrap();
    }
    // 缺少可核实的成交时间时不可猜测，重新进入待核实集合。
    session.refresh().await.unwrap();
    assert_eq!(session.assembly.state.account_records().count(), 1);
    assert!(session.assembly.state.market_needs_verification("123"));
    assert!(
        session
            .account
            .positions
            .get("123")
            .is_none_or(|p| p.is_zero())
    );
}

#[tokio::test]
async fn noop_waits_for_positive_open_lookup_before_retrying() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    let _h = cancel_harness(&mut session, &submitted, "OPEN").await;
    assert_eq!(
        session.drain_commands().last().unwrap().reason,
        "noop_pending_terminal"
    );
    tokio::time::sleep(Duration::from_millis(10)).await;
    session.start_cancel("c-1").unwrap();
    assert!(session.requests.is_empty());
    session.refresh().await.unwrap();
    session.start_cancel("c-1").unwrap();
    assert_eq!(session.drain_commands()[0].attempt, Some(2));
}

#[tokio::test]
async fn empty_cancel_releases_legacy_hold_and_late_match_still_books_once() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    let mut record = session.assembly.state.records()["c-1"].clone();
    record.details.as_mut().unwrap().intent.post_only = true;
    let now = pm_market_data::time::now_ns();
    let mut old = serde_json::to_value(&record).unwrap();
    old["details"]["executionEvidence"]["matchHoldUntilNs"] = json!(now + 60_000_000_000i64);
    let record = serde_json::from_value(old).unwrap();
    session.assembly.state.append(&record).unwrap();
    let before = session.account.free_collateral;
    let _h = cancel_harness(&mut session, &submitted, "CANCELLED").await;
    let event = WalletEvent::parse(json!({
        "type":"orderCancelled","orderHash":submitted["orderHash"],"orderId":submitted["orderId"],
        "timestamp":now/1_000_000,
        "details":{"marketId":123,"quoteType":"BID","quantity":"1.300","quantityFilled":"0.000"}
    }))
    .unwrap();
    assert!(session.apply_execution_event(&event).unwrap().is_none());
    assert!(session.account.free_collateral > before);
    let pending = |s: &Session, id: &str, time| {
        let mut m = context();
        m.market_id = id.into();
        s.account
            .snapshot(
                &m,
                [U256::from(123), U256::from(456)],
                &s.assembly.state,
                time,
            )
            .unwrap()
            .pending_yes_qty
    };
    assert_eq!(pending(&session, "123", now), 0.);
    assert_eq!(pending(&session, "124", now), 0.);
    let step = chain::approvals(56, false, false, OrderSide::Buy)
        .unwrap()
        .remove(0);
    session
        .wallet
        .apply_capacities(
            &[(step, integer("2000000000000000000").unwrap())],
            &session.assembly.state,
        )
        .unwrap();
    assert_eq!(
        session
            .wallet
            .permission_snapshot(&session.assembly.state)
            .unwrap()[0]
            .1,
        integer("2000000000000000000").unwrap()
    );
    let fill = WalletEvent::parse(submitted).unwrap();
    session.apply_execution_event(&fill).unwrap().unwrap();
    let position = session.account.positions["123"];
    assert!(position > U256::ZERO);
    assert!(session.apply_execution_event(&fill).unwrap().is_none());
    assert_eq!(session.account.positions["123"], position);
    assert_eq!(pending(&session, "123", now), 0.);
}

#[tokio::test]
async fn removed_and_matching_wallet_cancel_release_once_in_either_order_without_reads() {
    for ws_first in [false, true] {
        let (mut session, _dir, submitted, _) = tests::capture_fixture();
        let h = harness(&mut session, submitted.clone(), None).await;
        let event = WalletEvent::parse(json!({
            "type":"orderCancelled","orderHash":submitted["orderHash"],"orderId":submitted["orderId"],
            "timestamp":pm_market_data::time::now_ns()/1_000_000,
            "details":{"marketId":123,"quoteType":"BID","quantity":"1.300","quantityFilled":"0.000"}
        })).unwrap();
        let before = session.account.free_collateral;
        session.last_refresh = Instant::now() - Duration::from_secs(10);
        session.start_cancel("c-1").unwrap();
        if ws_first {
            assert!(session.apply_execution_event(&event).unwrap().is_none());
        }
        assert_eq!(before, session.account.free_collateral);
        session.wait_for_activity().await;
        let mut updates = session.poll().await.unwrap();
        if !ws_first {
            assert!(updates.is_empty());
            assert_eq!(before, session.account.free_collateral);
            assert!(session.recovery_task.is_none());
            updates.extend(session.apply_execution_event(&event).unwrap());
        }
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].status, pm_contracts::OrderEventStatus::Canceled);
        assert_eq!(updates[0].reason, "removed_confirmed_by_wallet");
        assert_eq!(session.account.free_collateral, 5.);
        assert!(session.apply_execution_event(&event).unwrap().is_none());
        assert!(session.poll().await.unwrap().is_empty());
        assert!(session.recovery_task.is_none() && session.requests.is_empty());
        assert!(session.ledgers["123"].due_cancels(i64::MAX).is_empty());
        {
            let remote = h.remote.lock().unwrap();
            assert_eq!((remote.lookups, remote.account_reads), (0, 0));
        }
        session
            .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
            .unwrap();
        assert!(session.account.positions["123"] > U256::ZERO);
    }
}

#[tokio::test]
async fn contradictory_cancels_before_http_keep_the_reservation_in_either_order() {
    for fills in [["0", "0.1"], ["0.1", "0"]] {
        let (mut session, _dir, submitted, _) = tests::capture_fixture();
        let _h = harness(&mut session, submitted.clone(), None).await;
        let before = session.account.free_collateral;
        session.start_cancel("c-1").unwrap();
        for filled in fills {
            let event = WalletEvent::parse(json!({
                "type":"orderCancelled","orderHash":submitted["orderHash"],"orderId":submitted["orderId"],
                "timestamp":pm_market_data::time::now_ns()/1_000_000,
                "details":{"marketId":123,"quoteType":"BID","quantity":"1.3","quantityFilled":filled}
            })).unwrap();
            assert!(session.apply_execution_event(&event).unwrap().is_none());
        }
        session.wait_for_activity().await;
        assert!(session.poll().await.unwrap().is_empty());
        assert_eq!(session.account.free_collateral, before);
        assert!(session.recovery_task.is_some());
    }
}

#[tokio::test]
async fn throttled_cancel_lookup_waits_then_only_rechecks_the_order() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    let h = cancel_harness(&mut session, &submitted, "CANCELLED").await;
    h.remote.lock().unwrap().limit_lookup = true;
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(session.poll().await.unwrap().is_empty());
    session.wait_for_activity().await;
    for _ in 0..5 {
        assert!(session.poll().await.unwrap().is_empty());
        assert!(session.requests.is_empty() && session.recovery_task.is_none());
    }
    assert!(!session.rest.limits.allows(Route::TradingRead));
    assert_eq!(h.remote.lock().unwrap().lookups, 1);
    h.remote.lock().unwrap().limit_lookup = false;
    session.rest.limits = Default::default();
    assert!(session.poll().await.unwrap().is_empty());
    assert_eq!(session.requests.len(), 1);
    session.wait_for_activity().await;
    assert_eq!(
        session.poll().await.unwrap()[0].status,
        pm_contracts::OrderEventStatus::Canceled
    );
    let remote = h.remote.lock().unwrap();
    assert_eq!((remote.lookups, remote.account_reads), (2, 0));
}

#[tokio::test]
async fn conflicting_fill_or_lost_stream_never_releases_on_wallet_cancel() {
    for lost in [false, true] {
        let (mut session, _dir, submitted, _) = tests::capture_fixture();
        let _h = cancel_harness(&mut session, &submitted, "CANCELLED").await;
        if lost {
            session
                .account
                .apply_stream_message(AccountStreamMessage::Disconnected);
        }
        let event=WalletEvent::parse(json!({
            "type":"orderCancelled","orderHash":submitted["orderHash"],"orderId":submitted["orderId"],
            "timestamp":pm_market_data::time::now_ns()/1_000_000,
            "details":{"marketId":123,"quoteType":"BID","quantity":"1.300","quantityFilled":if lost {"0.0"} else {"0.1"}}
        })).unwrap();
        let before = session.account.free_collateral;
        assert!(session.apply_execution_event(&event).unwrap().is_none());
        assert_eq!(before, session.account.free_collateral);
        assert!(
            session.assembly.state.records()["c-1"]
                .details
                .as_ref()
                .unwrap()
                .pending_cancel
        );
        assert!(session.poll().await.unwrap().is_empty());
        assert!(session.recovery_task.is_some());
    }
}

#[tokio::test]
async fn missing_wallet_event_escalates_absence_or_unseen_fill_without_release() {
    for absent in [true, false] {
        let (mut session, _dir, submitted, _) = tests::capture_fixture();
        let h = cancel_harness(&mut session, &submitted, "CANCELLED").await;
        {
            let mut remote = h.remote.lock().unwrap();
            remote.absent = absent;
            remote.closed.values_mut().next().unwrap()["amountFilled"] =
                "100000000000000000".into();
        }
        let before = session.account.free_collateral;
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(session.poll().await.unwrap().is_empty());
        assert_eq!(session.requests.len(), 1);
        session.wait_for_activity().await;
        assert!(session.poll().await.unwrap().is_empty());
        assert!(session.recovery_task.is_some());
        assert_eq!(session.account.free_collateral, before);
        assert!(!terminal(session.assembly.state.records()["c-1"].status));
        assert_eq!(h.remote.lock().unwrap().lookups, 1);
    }
}

#[tokio::test]
async fn slow_cancel_verification_survives_due_retries_and_ambiguous_ws() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    let h = cancel_harness(&mut session, &submitted, "CANCELLED").await;
    let event = WalletEvent::parse(
        json!({"type":"orderCancelled","orderHash":submitted["orderHash"],
        "orderId":submitted["orderId"],"timestamp":1794050000000i64}),
    )
    .unwrap();
    session.account_stream = Some(AccountStream::mock(vec![AccountStreamMessage::Event(
        event,
    )]));
    assert!(session.poll().await.unwrap().is_empty());
    assert!(session.recovery_task.is_none());
    assert_eq!(session.requests.len(), 1);
    let revision = session.revision;
    tokio::time::sleep(Duration::from_millis(10)).await;
    for _ in 0..72 {
        session.start_cancel("c-1").unwrap();
    }
    assert_eq!(revision, session.revision);
    tokio::time::timeout(Duration::from_secs(3), async {
        while !terminal(session.assembly.state.records()["c-1"].status) {
            session.poll().await.unwrap();
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let d = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap();
    assert_eq!(d.order_status, pm_contracts::OrderEventStatus::Canceled);
    assert!(!d.pending_cancel);
    assert_eq!(d.filled_wei, "0");
    assert_eq!(d.execution_evidence.cancel_attempts, 1);
    let remote = h.remote.lock().unwrap();
    assert_eq!((remote.lookups, remote.account_reads), (1, 0));
}

#[tokio::test]
async fn stale_background_proof_is_discarded_after_local_revision_changes() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    let initial = session.account.positions["123"];
    {
        let mut r = h.remote.lock().unwrap();
        r.rest_position = integer("2000000000000000000").unwrap();
        r.chain_position = r.rest_position;
    }
    let data = ReadRequest::new(&session.account, &session.assembly.state)
        .unwrap()
        .read(
            session.rest.clone(),
            session.rpc.clone(),
            session.wallet.trading_account(),
        )
        .await
        .unwrap();
    assert!(data.proof.is_some());
    session.recovery_revision = session.revision;
    session.recovery_task = Some(tokio::spawn(async move { Ok(data) }));
    tokio::time::sleep(Duration::from_millis(5)).await;
    session
        .apply_execution_event(&WalletEvent::parse(success).unwrap())
        .unwrap();
    session.poll().await.unwrap();
    assert_eq!(session.account.positions["123"], initial);
    assert!(!session.retry.due());
    session.poll().await.unwrap();
    assert!(session.recovery_task.is_none());
}

fn external_order(wallet: alloy_primitives::Address, filled: &str) -> Value {
    json!({"id":"external","marketId":123,"amount":"10000000000000000000","amountFilled":filled,"status":"OPEN",
        "order":{"hash":format!("0x{}","cd".repeat(32)),"maker":wallet,"signer":wallet,"tokenId":"123","side":0,"makerAmount":"4000000000000000000","takerAmount":"10000000000000000000"}})
}

#[tokio::test]
async fn disputed_removed_fill_requires_a_closed_resolved_market_and_no_matches() {
    use super::super::settlement::Phase;
    for confirmed in [false, true] {
        let (mut session, _dir, mut submitted, mut success) = tests::capture_fixture();
        let mut record = session.assembly.state.records()["c-1"].clone();
        record.details.as_mut().unwrap().intent.post_only = true;
        session.assembly.state.append(&record).unwrap();
        let h = cancel_harness(&mut session, &submitted, "CANCELLED").await;
        submitted["isMaker"] = true.into();
        session
            .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
            .unwrap();
        let quantity = session.account.positions["123"];
        assert!(quantity > U256::ZERO);
        if !confirmed {
            success = submitted;
            success["type"] = "orderTransactionFailed".into();
        }
        success["fill"]["executedValueWei"] = "1".into();
        session
            .apply_execution_event(&WalletEvent::parse(success).unwrap())
            .unwrap();
        // 仅有 REST 零成交，或链上尚未结算，均不能冲销。
        for payout in [None, Some((0, 0))] {
            h.remote.lock().unwrap().payout = payout;
            session.refresh().await.unwrap();
            assert_eq!(session.account.positions["123"], quantity);
        }
        h.remote.lock().unwrap().payout = Some((1, 0));
        h.remote.lock().unwrap().matches = None;
        let snapshot = ReadRequest::new(&session.account, &session.assembly.state)
            .unwrap()
            .read(
                session.rest.clone(),
                session.rpc.clone(),
                session.wallet.trading_account(),
            )
            .await
            .unwrap();
        assert!(snapshot.failed.is_empty());
        h.remote.lock().unwrap().matches = Some(vec![]);
        let updates = session.refresh().await.unwrap();
        let record = &session.assembly.state.records()["c-1"];
        let entry = record
            .details
            .as_ref()
            .unwrap()
            .settlements
            .values()
            .next()
            .unwrap();
        if confirmed {
            assert_eq!(entry.phase, Phase::Provisional);
            assert_eq!(session.account.positions["123"], quantity);
            assert!(record.needs_match_recovery(session.assembly.state.session_id));
        } else {
            assert_eq!(record.status, RecoveryStatus::Canceled);
            assert_eq!(entry.evidence.verified, Some(Phase::Failed));
            assert_eq!(session.account.positions["123"], U256::ZERO);
            assert_eq!(
                updates
                    .iter()
                    .filter(|u| u.fill_correction.is_some())
                    .count(),
                1
            );
            assert!(session.refresh().await.unwrap().is_empty());
            assert!(session.account.unresolved_orders.is_empty());
        }
    }
}

#[tokio::test]
async fn disputed_split_fill_preserves_verified_match_and_reverses_only_missing_leg_once() {
    use super::super::settlement::Phase;

    let (mut session, _dir, mut submitted, mut success) = tests::capture_fixture();
    let mut record = session.assembly.state.records()["c-1"].clone();
    record.details.as_mut().unwrap().intent.post_only = true;
    session.assembly.state.append(&record).unwrap();
    let h = cancel_harness(&mut session, &submitted, "CANCELLED").await;
    let first = "800000000000000000";
    let hash = submitted["orderHash"]
        .as_str()
        .unwrap()
        .to_ascii_lowercase();
    let id = submitted["settlementId"].as_str().unwrap().to_owned();
    for event in [&mut submitted, &mut success] {
        event["isMaker"] = true.into();
        event["fill"]["executedSizeWei"] = first.into();
        event["fill"]["executedValueWei"] = "769600000000000000".into();
    }
    success["fee"]["amountWei"] = "0".into();
    let mut second = submitted.clone();
    second["settlementId"] = "second".into();
    second["fill"]["executedSizeWei"] = "500000000000000000".into();
    second["fill"]["executedValueWei"] = "481000000000000000".into();
    let mut conflict = second.clone();
    conflict["type"] = "orderTransactionFailed".into();
    conflict["fill"]["executedValueWei"] = "1".into();
    // 实盘先收到第二笔的冲突终态，再收到第一笔成功回报。
    for event in [submitted, second, conflict, success] {
        session
            .apply_execution_event(&WalletEvent::parse(event).unwrap())
            .unwrap();
    }
    let before = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap()
        .settlements[&id]
        .clone();
    assert_eq!(before.phase, Phase::Confirmed);
    assert_eq!(
        session.account.positions["123"],
        integer("1300000000000000000").unwrap()
    );
    let matched = json!({
        "settlementId":id, "transactionHash":format!("0x{}", "ee".repeat(32)),
        "taker":{"hash":format!("0x{}", "ab".repeat(32))},
        "makers":[{"hash":hash,"price":"962000000000000000","quoteType":"Bid",
            "amount":first,"fee":{"amount":"0","type":"SHARES"}}]
    });
    let amount = integer(first).unwrap();
    let cash = integer("4230400000000000000").unwrap();
    {
        let mut r = h.remote.lock().unwrap();
        r.rest_position = amount;
        r.chain_position = amount;
        r.collateral = cash;
        r.closed.get_mut(&hash).unwrap()["amountFilled"] = first.into();
    }
    let mut other = matched.clone();
    other["settlementId"] = "second".into();
    let mut wrong = matched.clone();
    wrong["makers"][0]["price"] = "961000000000000000".into();
    for (payout, rows) in [
        (None, vec![matched.clone()]),
        (Some((0, 0)), vec![matched.clone()]),
        (Some((1, 1)), vec![]),
        (Some((1, 1)), vec![other]),
        (Some((1, 1)), vec![wrong]),
    ] {
        {
            let mut r = h.remote.lock().unwrap();
            r.payout = payout;
            r.matches = Some(rows);
        }
        let snapshot = ReadRequest::new(&session.account, &session.assembly.state)
            .unwrap()
            .read(
                session.rest.clone(),
                session.rpc.clone(),
                session.wallet.trading_account(),
            )
            .await
            .unwrap();
        assert!(snapshot.failed.is_empty());
    }
    h.remote.lock().unwrap().matches = Some(vec![matched]);
    let updates = session.refresh().await.unwrap();
    let d = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap();
    assert_eq!(d.settlements[&id], before);
    assert_eq!(
        d.settlements["second"].evidence.verified,
        Some(Phase::Failed)
    );
    assert_eq!(d.filled_wei, first);
    assert!(d.verification_required.is_none());
    assert_eq!(session.account.positions["123"], amount);
    assert_eq!(session.account.collateral, cash);
    assert_eq!(
        updates
            .iter()
            .filter(|u| u.fill_correction.is_some())
            .count(),
        1
    );
    assert!(session.refresh().await.unwrap().is_empty());
    assert!(session.account.unresolved_orders.is_empty());
    assert!(session.account.ready);
}

#[tokio::test]
async fn disputed_full_fill_waits_for_resolved_rematch_and_never_counts_both_ids() {
    use super::super::settlement::Phase;
    let (mut session, _dir, mut submitted, _) = tests::capture_fixture();
    let mut record = session.assembly.state.records()["c-1"].clone();
    record.details.as_mut().unwrap().intent.post_only = true;
    session.assembly.state.append(&record).unwrap();
    submitted["isMaker"] = true.into();
    let first = submitted["settlementId"].as_str().unwrap().to_owned();
    let h = harness(&mut session, submitted.clone(), None).await;
    let mut conflict = submitted.clone();
    conflict["type"] = "orderTransactionFailed".into();
    conflict["fill"]["executedValueWei"] = "1".into();
    let mut replacement = submitted.clone();
    replacement["settlementId"] = "replacement".into();
    let matched = json!({
        "settlementId":"replacement", "transactionHash":format!("0x{}", "ee".repeat(32)),
        "taker":{"hash":format!("0x{}", "ab".repeat(32))},
        "makers":[{"hash":submitted["orderHash"],"price":submitted["fill"]["executedPriceWei"],
            "quoteType":"Bid","amount":submitted["fill"]["executedSizeWei"],"fee":{"amount":"0","type":"SHARES"}}]
    });
    let initial_cash = session.account.collateral;
    // REST 换号也可能早于原编号的失败推送，不能把两笔满成叠加。
    let quantity = integer("1300000000000000000").unwrap();
    let cash = integer("3749400000000000000").unwrap();
    session
        .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
        .unwrap();
    {
        let mut remote = h.remote.lock().unwrap();
        remote.rest_position = quantity;
        remote.chain_position = quantity;
        remote.matches = Some(vec![matched.clone()]);
    }
    session.account.stream_fill_recovery_required = true;
    session.refresh().await.unwrap();
    assert!(!session.account.unresolved_orders.is_empty());
    assert_eq!(session.account.positions["123"], quantity);
    assert_eq!(session.account.collateral, initial_cash);
    for event in [conflict, replacement] {
        session
            .apply_execution_event(&WalletEvent::parse(event).unwrap())
            .unwrap();
    }
    let mut original = matched.clone();
    original["settlementId"] = first.clone().into();
    let mut wrong = matched.clone();
    wrong["makers"][0]["price"] = "961000000000000000".into();
    for (payout, rows) in [
        (None, vec![matched.clone()]),
        (Some((0, 0)), vec![matched.clone()]),
        (Some((1, 0)), vec![wrong]),
        (Some((1, 0)), vec![original, matched.clone()]),
    ] {
        {
            let mut remote = h.remote.lock().unwrap();
            remote.payout = payout;
            remote.rest_position = quantity;
            remote.chain_position = quantity;
            remote.matches = Some(rows);
        }
        session.refresh().await.unwrap();
        let record = &session.assembly.state.records()["c-1"];
        assert!(record.needs_match_recovery(session.assembly.state.session_id));
        assert_eq!(session.account.positions["123"], quantity);
        assert_eq!(session.account.collateral, initial_cash);
    }
    h.remote.lock().unwrap().matches = Some(vec![matched]);
    let mut restarted = Account::default();
    restarted.restore_baseline(&session.assembly.state).unwrap();
    session.account = restarted;
    session.refresh().await.unwrap();
    let record = &session.assembly.state.records()["c-1"];
    let d = record.details.as_ref().unwrap();
    assert_eq!(record.status, RecoveryStatus::Filled);
    assert_eq!(d.settlements[&first].evidence.verified, Some(Phase::Failed));
    assert_eq!(
        d.settlements["replacement"].evidence.verified,
        Some(Phase::Confirmed)
    );
    assert_eq!(d.applied_settlement_ids, ["replacement"]);
    assert!(!d.pending_cancel && d.verification_required.is_none());
    assert_eq!(d.filled_wei, quantity.to_string());
    assert_eq!(d.net_filled_wei, d.filled_wei);
    assert_eq!(session.account.positions["123"], quantity);
    assert_eq!(session.account.collateral, cash);
    assert!(session.account.unresolved_orders.is_empty());
    assert!(session.refresh().await.unwrap().is_empty());
    assert_eq!(session.account.positions["123"], quantity);
    assert_eq!(session.account.collateral, cash);
}

#[tokio::test]
async fn chain_failure_and_cancel_do_not_authorize_unverified_fill_reversal() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    session
        .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
        .unwrap();
    let quantity = session.account.positions["123"];
    let mut signal = submitted.clone();
    signal["type"] = "orderTransactionFailed".into();
    signal.as_object_mut().unwrap().remove("fill");
    session
        .apply_execution_event(&WalletEvent::parse(signal).unwrap())
        .unwrap();
    let h = harness(&mut session, submitted.clone(), None).await;
    {
        let mut r = h.remote.lock().unwrap();
        r.rest_position = U256::ZERO;
        r.chain_position = U256::ZERO;
        r.collateral = integer("5000000000000000000").unwrap();
        r.failed = true;
        r.closed.insert(submitted["orderHash"].as_str().unwrap().into(),json!({"id":submitted["orderId"],"marketId":123,
            "amount":"1300000000000000000","amountFilled":"0","status":"CANCELLED","order":{"hash":submitted["orderHash"],"maker":session.wallet.trading_account(),"signer":session.wallet.trading_account(),"tokenId":"123","side":0,"makerAmount":"1250600000000000000","takerAmount":"1300000000000000000"}}));
    }
    for _ in 0..2 {
        let updates = session.refresh().await.unwrap();
        assert!(updates.iter().all(|u| u.fill_correction.is_none()));
        assert_eq!(session.account.positions["123"], quantity);
        assert_eq!(
            session.account.collateral,
            integer("5000000000000000000").unwrap()
        );
        assert_eq!(session.account.free_collateral, 3.7494);
        assert!(
            session.assembly.state.records()["c-1"]
                .details
                .as_ref()
                .unwrap()
                .needs_verification(session.assembly.state.session_id)
        );
        assert!(
            !session
                .account
                .snapshot(
                    &context(),
                    [U256::from(123), U256::from(456)],
                    &session.assembly.state,
                    pm_market_data::time::now_ns()
                )
                .unwrap()
                .opening_allowed
        );
    }
    assert_eq!(
        session.assembly.state.records()["c-1"].status,
        super::super::execution_state::RecoveryStatus::Canceled
    );
}

#[tokio::test]
async fn external_orders_reserve_partial_remainders_survive_restart_and_are_not_cancelled() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    let own_filled = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap()
        .net_filled_wei
        .clone();
    for (filled, pending, cash) in [
        ("3000000000000000000", 7., 0.9494),
        ("4000000000000000000", 6., 1.3494),
    ] {
        {
            h.remote.lock().unwrap().open =
                vec![external_order(session.wallet.trading_account(), filled)];
        }
        session.refresh().await.unwrap();
        let s = session
            .account
            .snapshot(
                &context(),
                [U256::from(123), U256::from(456)],
                &session.assembly.state,
                pm_market_data::time::now_ns(),
            )
            .unwrap();
        assert_eq!(s.pending_yes_qty, pending);
        assert_eq!(session.inflight_counts("123"), [1, 0]);
        assert_eq!(session.inflight_counts("124"), [0, 0]);
        assert!((s.free_collateral - cash).abs() < 1e-10);
        assert!(s.opening_allowed);
        let mut restored = Account::default();
        restored.restore_baseline(&session.assembly.state).unwrap();
        assert!((restored.free_collateral - cash).abs() < 1e-10);
    }
    assert!(session.cancel_all().await.unwrap().is_empty());
    assert_eq!(h.writes.load(Ordering::SeqCst), 0);
    let mut closed = h.remote.lock().unwrap().open.pop().unwrap();
    for _ in 0..2 {
        session.refresh().await.unwrap();
        assert!(!session.account.ready);
        assert!((session.account.free_collateral - 1.3494).abs() < 1e-10);
    }
    {
        let mut r = h.remote.lock().unwrap();
        closed["status"] = "CANCELLED".into();
        r.closed
            .insert(closed["order"]["hash"].as_str().unwrap().into(), closed);
    }
    session.refresh().await.unwrap();
    assert_eq!(session.account.external_orders, 0);
    assert!((session.account.free_collateral - 3.7494).abs() < 1e-10);
    assert_eq!(
        session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .net_filled_wei,
        own_filled
    );
}

#[tokio::test]
async fn cancel_network_error_keeps_pending_state_and_shutdown_reports_it() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    let writes = Arc::new(AtomicUsize::new(0));
    let calls = writes.clone();
    let app = Router::new().route(
        "/v1/orders/remove",
        post(move || {
            let calls = calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "<html>temporarily unavailable</html>",
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    session.rest = PredictRest::mock(format!("http://{}", listener.local_addr().unwrap()));
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    session.sync_orders(&[]).unwrap();
    assert!(session.cancel("c-1").await.unwrap().is_none());
    assert!(session.account.ready);
    assert!(session.retry.due());
    assert!(session.failed_cancels.contains("c-1"));
    assert!(
        session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .pending_cancel
    );
    assert!(session.cancel("c-1").await.unwrap().is_none());
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    // 停机不能把尚未确认的撤单包装成成功。
    assert!(session.cancel_all().await.is_err());
    session
        .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
        .unwrap();
    assert!(session.account.positions["123"] > U256::ZERO);
    task.abort();
}

#[tokio::test]
async fn external_submitted_waits_for_match_evidence_before_releasing_recovery_protection() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted.clone(), Some(&success)).await;
    let mut event = submitted;
    event["orderHash"] = format!("0x{}", "cd".repeat(32)).into();
    event["orderId"] = "external".into();
    event["settlementId"] = "external-first".into();
    session
        .apply_execution_event(&WalletEvent::parse(event.clone()).unwrap())
        .unwrap();
    {
        let mut r = h.remote.lock().unwrap();
        r.open = vec![external_order(
            session.wallet.trading_account(),
            "3000000000000000000",
        )];
        r.external_visible = false;
    }
    session.refresh().await.unwrap();
    assert!(!session.account.ready);
    assert!(!session.account.external_signals.is_empty());
    {
        h.remote.lock().unwrap().external_visible = true;
    }
    session.refresh().await.unwrap();
    assert!(session.account.ready);
    assert!(session.account.external_signals.is_empty());
    let sequence = session
        .account
        .last_inventory_adjustment
        .as_ref()
        .unwrap()
        .sequence;
    session
        .apply_execution_event(&WalletEvent::parse(event).unwrap())
        .unwrap();
    assert_eq!(
        session
            .account
            .last_inventory_adjustment
            .as_ref()
            .unwrap()
            .sequence,
        sequence
    );
    assert!(session.account.ready);
}

#[tokio::test]
async fn external_event_does_not_drop_following_local_fill_and_web_cancel_preserves_late_fill() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    let mut external = submitted.clone();
    external["orderHash"] = format!("0x{}", "cd".repeat(32)).into();
    session.account_stream = Some(AccountStream::mock(vec![
        AccountStreamMessage::Event(WalletEvent::parse(external).unwrap()),
        AccountStreamMessage::Event(WalletEvent::parse(submitted.clone()).unwrap()),
    ]));
    let updates = session.poll().await.unwrap();
    assert_eq!(updates.len(), 1);
    assert!(session.account.positions["123"] > U256::ZERO);
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    let mut cancel = submitted.clone();
    cancel["type"] = "orderCancelled".into();
    cancel["reason"] = "selfTradePrevention".into();
    let update = session
        .apply_execution_event(&WalletEvent::parse(cancel).unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(update.status, pm_contracts::OrderEventStatus::Canceled);
    assert_eq!(update.filled_quantity, 0.);
    session
        .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
        .unwrap();
    assert!(session.account.positions["123"] > U256::ZERO);
}

#[test]
fn failed_external_settlement_ignores_late_submitted_after_restart_and_rejects_success() {
    let (mut session, _dir, mut submitted, success) = tests::capture_fixture();
    session
        .apply_execution_event(&WalletEvent::parse(success).unwrap())
        .unwrap();
    submitted["orderHash"] = format!("0x{}", "cd".repeat(32)).into();
    submitted["orderId"] = "external".into();
    submitted["settlementId"] = "external-failed".into();
    let mut failed = submitted.clone();
    failed["type"] = "orderTransactionFailed".into();
    session
        .apply_execution_event(&WalletEvent::parse(failed.clone()).unwrap())
        .unwrap();
    session
        .assembly
        .state
        .save_account_baseline(&session.account)
        .unwrap();
    let mut restored = Account::default();
    restored.restore_baseline(&session.assembly.state).unwrap();
    session.account = restored;
    session.account.ready = true;
    let before = session.account.positions.clone();
    for event in [submitted.clone(), failed] {
        assert!(
            session
                .apply_execution_event(&WalletEvent::parse(event).unwrap())
                .unwrap()
                .is_none()
        );
        assert!(session.account.ready);
        assert_eq!(session.account.positions, before);
    }
    submitted["type"] = "orderTransactionSuccess".into();
    assert!(
        session
            .apply_execution_event(&WalletEvent::parse(submitted).unwrap())
            .is_err()
    );
}

#[tokio::test]
async fn ambiguous_legacy_cumulative_fill_is_protected_without_reaccounting() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let _h = harness(&mut session, submitted, Some(&success)).await;
    session
        .assembly
        .state
        .save_account_baseline(&session.account)
        .unwrap();
    let mut record = session.assembly.state.records()["c-1"].clone();
    record.details.as_mut().unwrap().settlements.clear();
    session.assembly.state.append(&record).unwrap();
    let before = session.account.positions.clone();
    let cash = session.account.collateral;
    assert!(
        session
            .refresh()
            .await
            .unwrap_err()
            .to_string()
            .contains("explicit coverage reconciliation required")
    );
    assert_eq!(session.account.positions, before);
    assert_eq!(session.account.collateral, cash);
    assert!(session.account.last_inventory_adjustment.is_none());
    assert_eq!(
        session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .net_filled_wei,
        record.details.as_ref().unwrap().net_filled_wei
    );
    assert!(!session.account.ready);
}

#[tokio::test]
async fn external_recovery_rejects_foreign_account_before_publishing_inventory() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted.clone(), Some(&success)).await;
    let mut event = submitted;
    let hash = format!("0x{}", "cd".repeat(32));
    event["orderHash"] = hash.clone().into();
    event["orderId"] = "external".into();
    event["settlementId"] = "external-first".into();
    session
        .apply_execution_event(&WalletEvent::parse(event).unwrap())
        .unwrap();
    let mut foreign = external_order(Address::repeat_byte(0x99), "0");
    foreign["status"] = "CANCELLED".into();
    h.remote.lock().unwrap().closed.insert(hash, foreign);
    let before = session.account.positions.clone();
    let error = session.refresh().await.unwrap_err();
    assert!(error.to_string().contains("account mismatch"), "{error:#}");
    assert_eq!(session.account.positions, before);
    assert!(session.account.last_inventory_adjustment.is_none());
    assert!(!session.account.ready);
}

#[tokio::test]
async fn provisional_buy_can_be_sold_once_with_pending_sales_preserved() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    session
        .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
        .unwrap();
    let _h = harness(&mut session, submitted, None).await;
    let mut intent = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap()
        .intent
        .clone();
    intent.side = OrderSide::Sell;
    intent.limit_price = Some(0.96);
    intent.quantity = 1.;
    let (id, _) = session.submit(&intent, &context()).await.unwrap();
    assert_eq!(
        session.assembly.state.records()[&id].status,
        super::super::execution_state::RecoveryStatus::Unknown
    );
    intent.quantity = 0.3;
    assert!(
        session
            .submit(&intent, &context())
            .await
            .unwrap_err()
            .to_string()
            .contains("sell exceeds")
    );
    intent.quantity = 0.29;
    session.submit(&intent, &context()).await.unwrap();
    let view = session
        .account
        .snapshot(
            &context(),
            [U256::from(123), U256::from(456)],
            &session.assembly.state,
            pm_market_data::time::now_ns(),
        )
        .unwrap();
    assert!((view.pending_reduce_yes_qty - 1.29).abs() < 1e-10);
    assert!((view.yes_position_qty - 1.298972972972973).abs() < 1e-10);
    assert_eq!(view.free_collateral, 3.7494);
}

#[tokio::test]
async fn reconnect_and_quarantine_require_fresh_venue_evidence_and_keep_independent_market_open() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    session
        .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
        .unwrap();
    let quantity = session.account.positions["123"];
    session.assembly.state.session_id += 1;
    let replay = session
        .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
        .unwrap()
        .unwrap();
    assert!(!replay.reason.is_empty());
    let mut incomplete_success = success.clone();
    incomplete_success.as_object_mut().unwrap().remove("fill");
    session
        .apply_execution_event(&WalletEvent::parse(incomplete_success).unwrap())
        .unwrap();
    assert_eq!(
        session.account.collateral,
        integer("5000000000000000000").unwrap()
    );
    assert_eq!(session.account.positions["123"], quantity);
    let h = harness(&mut session, submitted.clone(), None).await;
    h.remote.lock().unwrap().absent = true;
    session.refresh().await.unwrap();
    let view = |session: &Session, market: &str| {
        let mut c = context();
        c.market_id = market.into();
        session
            .account
            .snapshot(
                &c,
                [U256::from(123), U256::from(456)],
                &session.assembly.state,
                pm_market_data::time::now_ns(),
            )
            .unwrap()
    };
    assert!(!view(&session, "123").opening_allowed);
    assert!(view(&session, "456").opening_allowed);
    h.remote.lock().unwrap().absent = false;
    session.refresh().await.unwrap();
    let d = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap();
    assert!(!d.needs_verification(session.assembly.state.session_id));
    assert_eq!(
        d.settlements.values().next().unwrap().evidence.verified,
        Some(super::super::settlement::Phase::Confirmed)
    );
    assert!(view(&session, "123").opening_allowed);
    assert_eq!(session.account.positions["123"], quantity);
    assert_eq!(session.account.free_collateral, 3.7494);
    assert!(
        session
            .apply_execution_event(&WalletEvent::parse(success).unwrap())
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn rpc_outage_defers_reconciliation_only_after_a_trusted_baseline() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    h.remote.lock().unwrap().rpc_unavailable = true;
    session.account.updated_at_ns -= 121_000_000_000;
    session.refresh().await.unwrap();
    assert!(session.ready(pm_market_data::time::now_ns()));
    assert_eq!(session.account.free_collateral, 3.7494);
    session.account.baseline_verified = false;
    let initial = ReadRequest::new(&session.account, &session.assembly.state).unwrap();
    assert!(
        initial
            .read(
                session.rest.clone(),
                session.rpc.clone(),
                session.wallet.trading_account()
            )
            .await
            .is_err()
    );
    session.account.baseline_verified = true;
    {
        let mut remote = h.remote.lock().unwrap();
        remote.open.push(external_order(
            session.wallet.trading_account(),
            "3000000000000000000",
        ));
        remote.rest_position += integer("3000000000000000000").unwrap();
    }
    session.refresh().await.unwrap();
    assert!(!session.ready(pm_market_data::time::now_ns()));
    assert_eq!(
        session.account.positions["123"],
        integer("1298972972972972973").unwrap()
    );
}

#[tokio::test]
async fn recovery_match_query_includes_old_fills_only_while_rechecking_them() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    session.refresh().await.unwrap();
    session.account.freeze();
    session.refresh().await.unwrap();
    assert_eq!(h.remote.lock().unwrap().executed_after, Some(0));
    session.refresh().await.unwrap();
    assert!(h.remote.lock().unwrap().executed_after.unwrap() > 0);

    let mut old = session.assembly.state.records()["c-1"].clone();
    old.updated_at_ns -= 180_000_000_000;
    session.assembly.state.append(&old).unwrap();
    let before = {
        let mut r = h.remote.lock().unwrap();
        r.matches = Some(vec![]);
        r.lookups
    };
    session.account.freeze();
    session.refresh().await.unwrap();
    assert_eq!(h.remote.lock().unwrap().lookups, before);
    assert!(h.remote.lock().unwrap().executed_after.unwrap() > 0);
    assert!(session.account.unresolved_orders.is_empty());
    h.remote.lock().unwrap().matches = None;
    session.refresh().await.unwrap();
    assert_eq!(h.remote.lock().unwrap().lookups, before + 1);
}

#[tokio::test]
async fn verified_failed_settlement_does_not_block_complete_match_coverage() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let mut failed = submitted.clone();
    failed["type"] = "orderTransactionFailed".into();
    failed["settlementId"] = "failed-attempt".into();
    session
        .apply_execution_event(&WalletEvent::parse(failed).unwrap())
        .unwrap();
    let h = harness(&mut session, submitted, Some(&success)).await;
    let collateral = session.account.collateral;
    let position = session.account.positions["123"];
    session.account.freeze();
    h.remote.lock().unwrap().matches = Some(vec![]);
    session.refresh().await.unwrap();
    assert_eq!(session.account.unresolved_orders.len(), 1);
    h.remote.lock().unwrap().matches = None;
    session.refresh().await.unwrap();
    assert!(session.account.unresolved_orders.is_empty());
    assert!(!session.account.stream_fill_recovery_required);
    assert_eq!(session.account.collateral, collateral);
    assert_eq!(session.account.positions["123"], position);
}

#[tokio::test]
async fn malformed_venue_coverage_is_quarantined_without_inventing_a_fill() {
    for missing in [false, true] {
        let (mut session, _dir, submitted, _) = tests::capture_fixture();
        session
            .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
            .unwrap();
        let h = harness(&mut session, submitted, None).await;
        let mut data = ReadRequest::new(&session.account, &session.assembly.state)
            .unwrap()
            .read(
                session.rest.clone(),
                session.rpc.clone(),
                session.wallet.trading_account(),
            )
            .await
            .unwrap();
        if missing {
            data.matches.clear();
        } else {
            let mut conflicting = data.matches[0].clone();
            conflicting["taker"]["fee"]["amount"] = "1".into();
            data.matches.push(conflicting);
        }
        h.remote.lock().unwrap().matches = Some(data.matches.clone());
        session
            .account
            .apply_refresh(
                data,
                session.wallet.trading_account(),
                &mut session.assembly.state,
                pm_market_data::time::now_ns(),
            )
            .unwrap();
        let journal = _dir.path().join("execution-recovery.jsonl");
        let bytes = std::fs::read(&journal).unwrap();
        session.refresh().await.unwrap();
        assert_eq!(std::fs::read(journal).unwrap(), bytes);
        assert!(
            session.assembly.state.records()["c-1"]
                .details
                .as_ref()
                .unwrap()
                .needs_verification(session.assembly.state.session_id)
        );
        assert_eq!(
            session.account.collateral,
            integer("5000000000000000000").unwrap()
        );
        assert_eq!(
            session.account.positions["123"],
            integer("1298972972972972973").unwrap()
        );
        assert_eq!(h.writes.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn first_venue_verification_can_correct_stream_facts_but_second_conflict_is_fatal() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    session
        .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
        .unwrap();
    let h = harness(&mut session, submitted, None).await;
    let mut data = ReadRequest::new(&session.account, &session.assembly.state)
        .unwrap()
        .read(
            session.rest.clone(),
            session.rpc.clone(),
            session.wallet.trading_account(),
        )
        .await
        .unwrap();
    data.matches[0]["priceExecuted"] = "960000000000000000".into();
    data.collateral = integer("3752000000000000000").unwrap();
    session
        .account
        .apply_refresh(
            data,
            session.wallet.trading_account(),
            &mut session.assembly.state,
            pm_market_data::time::now_ns(),
        )
        .unwrap();
    assert_eq!(
        session.account.collateral,
        integer("3752000000000000000").unwrap()
    );
    // 强制一次定向核实，使已有权威结果与不同价格的新权威结果相遇。
    let mut record = session.assembly.state.records()["c-1"].clone();
    record.details.as_mut().unwrap().verification_required = Some("verify again".into());
    session.assembly.state.append(&record).unwrap();
    assert!(
        session
            .refresh()
            .await
            .unwrap_err()
            .to_string()
            .contains("conflicting venue")
    );
    assert_eq!(
        session.account.collateral,
        integer("3752000000000000000").unwrap()
    );
    assert!(session.account.projection_invalid || !session.account.ready);
    assert_eq!(h.writes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn provisional_buy_sell_quarantine_and_venue_confirmation_survive_process_restart() {
    let mut reference = None;
    for restart in [false, true] {
        let (mut session, dir, submitted, success) = tests::capture_fixture();
        session
            .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
            .unwrap();
        let h = harness(&mut session, submitted.clone(), None).await;
        let mut intent = session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .intent
            .clone();
        intent.side = OrderSide::Sell;
        intent.quantity = 1.;
        intent.limit_price = Some(0.96);
        let (sale_id, _) = session.submit(&intent, &context()).await.unwrap();
        let sale = session.assembly.state.records()[&sale_id].clone();
        let d = sale.details.as_ref().unwrap();
        let mut sale_event = submitted.clone();
        sale_event["orderHash"] = sale.order_hash.clone().unwrap().into();
        sale_event["orderId"] = d.order_id.clone().unwrap().into();
        sale_event["settlementId"] = "sale-settlement".into();
        sale_event["details"]["quoteType"] = "ASK".into();
        sale_event["isMaker"] = true.into();
        sale_event["fill"] = json!({"executedSizeWei":"1000000000000000000","executedPriceWei":"960000000000000000","executedValueWei":"960000000000000000"});
        session
            .apply_execution_event(&WalletEvent::parse(sale_event.clone()).unwrap())
            .unwrap();
        assert_eq!(session.account.free_collateral, 3.7494);
        let mut failed = submitted.clone();
        failed["type"] = "orderTransactionFailed".into();
        failed.as_object_mut().unwrap().remove("fill");
        session
            .apply_execution_event(&WalletEvent::parse(failed).unwrap())
            .unwrap();
        session
            .apply_execution_event(&WalletEvent::parse(success).unwrap())
            .unwrap();
        assert_eq!(session.account.free_collateral, 3.7494);
        let mut data = ReadRequest::new(&session.account, &session.assembly.state)
            .unwrap()
            .read(
                session.rest.clone(),
                session.rpc.clone(),
                session.wallet.trading_account(),
            )
            .await
            .unwrap();
        data.matches.push(json!({"settlementId":"sale-settlement","transactionHash":format!("0x{}","fe".repeat(32)),"priceExecuted":"960000000000000000",
            "taker":{"hash":format!("0x{}","ff".repeat(32)),"quoteType":"Bid","amount":"1000000000000000000","fee":{"amount":"0","type":"SHARES"}},
        "makers":[{"hash":sale.order_hash,"quoteType":"Ask","price":"960000000000000000","amount":"1000000000000000000","fee":{"amount":"0","type":"COLLATERAL"}}]}));
        data.remote.insert(sale.order_hash.clone().unwrap(),Some(serde_json::from_value(json!({"id":d.order_id,"marketId":123,"amount":d.maker_amount,"amountFilled":d.maker_amount,"status":"FILLED",
            "order":{"hash":sale.order_hash,"maker":session.wallet.trading_account(),"signer":session.wallet.trading_account(),"tokenId":"123","side":1,"makerAmount":d.maker_amount,"takerAmount":d.taker_amount}})).unwrap()));
        data.positions
            .insert("123".into(), integer("298972972972972973").unwrap());
        data.collateral = integer("4709400000000000000").unwrap();
        if restart {
            let identity = serde_json::from_slice(
                &std::fs::read(dir.path().join("predict-execution.json")).unwrap(),
            )
            .unwrap();
            let (placeholder, placeholder_dir, _, _) = tests::capture_fixture();
            drop(std::mem::replace(
                &mut session.assembly.state,
                placeholder.assembly.state,
            ));
            session.assembly.state =
                super::super::execution_state::PredictExecutionState::open(dir.path(), &identity)
                    .unwrap();
            drop(placeholder_dir);
            session.account = Account::default();
            session
                .account
                .restore_baseline(&session.assembly.state)
                .unwrap();
            assert_eq!(
                session.account.positions["123"],
                integer("298972972972972973").unwrap()
            );
            assert_eq!(session.account.free_collateral, 3.7494);
            session.sync_orders(&[]).unwrap();
        }
        let updates = session
            .account
            .apply_refresh(
                data,
                session.wallet.trading_account(),
                &mut session.assembly.state,
                pm_market_data::time::now_ns(),
            )
            .unwrap();
        session.finish_refresh(updates).unwrap();
        assert!(session.assembly.state.records().values().all(|r| {
            !r.details
                .as_ref()
                .unwrap()
                .needs_verification(session.assembly.state.session_id)
        }));
        let result = (
            session.account.positions.clone(),
            session.account.collateral,
            session.account.free_collateral,
        );
        assert_eq!(result.1, integer("4709400000000000000").unwrap());
        assert_eq!(result.2, 4.7094);
        if let Some(expected) = &reference {
            assert_eq!(&result, expected);
        } else {
            reference = Some(result);
        }
        session
            .assembly
            .state
            .save_account_baseline(&session.account)
            .unwrap();
        let mut restored = Account::default();
        restored.restore_baseline(&session.assembly.state).unwrap();
        assert_eq!(restored.positions, session.account.positions);
        assert_eq!(restored.collateral, session.account.collateral);
        assert_eq!(h.writes.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn first_fill_from_prior_session_waits_for_rest_and_retains_its_original_time() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    session.assembly.state.session_id += 1;
    session
        .apply_execution_event(&WalletEvent::parse(submitted.clone()).unwrap())
        .unwrap();
    assert!(session.account.positions.is_empty());
    let d = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap();
    let entry = d.settlements.values().next().unwrap();
    assert_eq!(entry.net, U256::ZERO);
    assert_eq!(entry.economic_at_ns, Some(1_793_509_392_765_000_000));
    let _h = harness(&mut session, submitted.clone(), None).await;
    session.refresh().await.unwrap();
    assert_eq!(
        session.account.positions["123"],
        integer("1298972972972972973").unwrap()
    );
    assert_eq!(
        session.account.collateral,
        integer("3749400000000000000").unwrap()
    );
    assert!(
        !session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .needs_verification(session.assembly.state.session_id)
    );
    // 非法迟到消息只能要求重新核实，不能抹掉已有权威来源或再次入账。
    let mut invalid = submitted;
    invalid.as_object_mut().unwrap().remove("isMaker");
    session
        .apply_execution_event(&WalletEvent::parse(invalid).unwrap())
        .unwrap();
    session.refresh().await.unwrap();
    assert_eq!(
        session.account.positions["123"],
        integer("1298972972972972973").unwrap()
    );
    assert!(
        !session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .needs_verification(session.assembly.state.session_id)
    );
}

#[tokio::test]
async fn canceled_maker_without_wallet_fills_recovers_once_from_timestamped_matches() {
    let (mut session, _dir, submitted, _) = tests::capture_fixture();
    let mut record = session.assembly.state.records()["c-1"].clone();
    record.details.as_mut().unwrap().intent.post_only = true;
    session.assembly.state.append(&record).unwrap();
    let h = cancel_harness(&mut session, &submitted, "CANCELLED").await;
    session.account.freeze();
    session.refresh().await.unwrap();
    assert_eq!(session.assembly.state.account_records().count(), 0);
    let executed = chrono::Utc::now() - chrono::Duration::seconds(2);
    let fill = json!({
        "settlementId":submitted["settlementId"],
        "transactionHash":format!("0x{}","ee".repeat(32)),
        "executedAt":executed.to_rfc3339(),
        "priceExecuted":"962000000000000000",
        "taker":{"hash":format!("0x{}","ab".repeat(32))},
        "makers":[{"hash":submitted["orderHash"], "price":"962000000000000000",
                   "quoteType":"Bid","amount":"1300000000000000000","fee":{"amount":"0","type":"COLLATERAL"}}]
    });
    let net = integer("1300000000000000000").unwrap();
    let cash = integer("3749400000000000000").unwrap();
    {
        let mut r = h.remote.lock().unwrap();
        r.matches = Some(vec![fill]);
        r.absent = true;
    }
    // 同一笔成交先在 matches 出现，查单先缺失，随后累计量仍为零。
    for _ in 0..2 {
        session.refresh().await.unwrap();
        assert!(session.assembly.state.market_needs_verification("123"));
        assert_eq!(session.account.unresolved_orders.len(), 1);
        assert!(
            session
                .account
                .positions
                .get("123")
                .is_none_or(|p| p.is_zero())
        );
        h.remote.lock().unwrap().absent = false;
    }
    {
        let mut r = h.remote.lock().unwrap();
        r.closed.clear();
        r.rest_position = net;
        r.chain_position = net;
        r.collateral = cash;
    }
    for _ in 0..2 {
        session.refresh().await.unwrap();
        let state = &session.assembly.state;
        assert_eq!(state.account_records().count(), 1);
        assert!(!state.market_needs_verification("123"));
        let d = state.records()["c-1"].details.as_ref().unwrap();
        assert_eq!(d.settlements.len(), 1);
        let entry = d.settlements.values().next().unwrap();
        assert_eq!(entry.economic_at_ns, executed.timestamp_nanos_opt());
        assert!(entry.fact.as_ref().unwrap().is_maker);
        assert_eq!(session.account.positions["123"], net);
        assert_eq!(session.account.collateral, cash);
        assert!(terminal(state.records()["c-1"].status));
    }
    let mut restored = Account::default();
    restored.restore_baseline(&session.assembly.state).unwrap();
    assert_eq!(restored.positions["123"], net);
    assert_eq!(restored.collateral, cash);
}

#[tokio::test]
async fn missing_post_keeps_collateral_before_any_settlement() {
    let (mut s, _dir, submitted, _) = tests::capture_fixture();
    let h = harness(&mut s, submitted, None).await;
    let mut r = s.assembly.state.records()["c-1"].clone();
    r.status = RecoveryStatus::Unknown;
    let d = r.details.as_mut().unwrap();
    d.intent.post_only = true;
    d.order_id = None;
    d.order_status = pm_contracts::OrderEventStatus::Submitted;
    d.pending_cancel = true;
    d.execution_evidence = Default::default();
    d.intent.quantity = 5.;
    d.intent.limit_price = Some(0.5);
    d.taker_amount = "5000000000000000000".into();
    d.maker_amount = "2500000000000000000".into();
    let mut next = d.intent.clone();
    next.limit_price = Some(0.52);
    s.assembly.state.append(&r).unwrap();
    {
        let mut remote = h.remote.lock().unwrap();
        remote.absent = true;
        remote.rest_position = U256::ZERO;
        remote.chain_position = U256::ZERO;
        remote.matches = Some(vec![]);
        remote.collateral = s.account.collateral;
    }
    s.account.recompute_available(&s.assembly.state).unwrap();
    let initial = s.account.free_collateral;
    s.refresh().await.unwrap();
    let snap = s
        .account
        .snapshot(
            &context(),
            [U256::from(123), U256::from(456)],
            &s.assembly.state,
            pm_market_data::time::now_ns(),
        )
        .unwrap();
    assert_eq!(initial, 2.50);
    assert_eq!((snap.pending_yes_qty, snap.free_collateral), (5., initial));
    assert_eq!(s.account.unresolved_orders.len(), 1);
    let mut ctx = context();
    ctx.expiry_ns = pm_market_data::time::now_ns() + 200_000_000_000;
    s.enable_ladder();
    let (id, denied) = s.start_submit(&next, &ctx).unwrap();
    assert!(denied.is_none());
    s.wait_for_activity().await;
    let prepared = s.poll_requests().unwrap();
    assert!(s.has_prepared_quotes(), "{prepared:?}");
    s.dispatch_ladder(|_| Some((i64::MAX, 10))).unwrap();
    assert!(s.requests.is_empty());
    let updates = s.poll().await.unwrap();
    assert!(
        updates
            .iter()
            .any(|u| u.client_order_id == id && u.reason == "insufficient_free_collateral")
    );
    assert_eq!(s.account.free_collateral, initial);
}

#[tokio::test]
async fn partial_cancel_keeps_second_match_until_order_detail_catches_up() {
    let (mut s, _dir, submitted, _) = tests::capture_fixture();
    let mut r = s.assembly.state.records()["c-1"].clone();
    r.details.as_mut().unwrap().intent.post_only = true;
    s.assembly.state.append(&r).unwrap();
    let h = cancel_harness(&mut s, &submitted, "CANCELLED").await;
    let when = (chrono::Utc::now() - chrono::Duration::seconds(2)).to_rfc3339();
    let newfill = |id: &str| {
        json!({
            "settlementId":id,
            "transactionHash":format!("0x{}","ee".repeat(32)),
            "executedAt":when,
            "priceExecuted":"962000000000000000",
            "taker":{"hash":format!("0x{}","ab".repeat(32))},
            "makers":[{"hash":submitted["orderHash"], "price":"962000000000000000",
                       "quoteType":"Bid","amount":"500000000000000000","fee":{"amount":"0","type":"COLLATERAL"}}]
        })
    };
    let hash = submitted["orderHash"]
        .as_str()
        .unwrap()
        .to_ascii_lowercase();
    {
        let mut m = h.remote.lock().unwrap();
        m.matches = Some(vec![newfill("match1")]);
        m.closed.get_mut(&hash).unwrap()["amountFilled"] = "500000000000000000".into();
        m.rest_position = integer("500000000000000000").unwrap();
        m.chain_position = m.rest_position;
        m.collateral = integer("4519000000000000000").unwrap();
    }
    s.refresh().await.unwrap();
    let half = integer("500000000000000000").unwrap();
    assert_eq!(s.account.positions["123"], half);
    // 第二笔单独出现时恰好等于旧累计量。缺少第一笔流水时仍须等待。
    for rows in [
        vec![newfill("match2")],
        vec![newfill("match1"), newfill("match2")],
        vec![newfill("match1")],
    ] {
        h.remote.lock().unwrap().matches = Some(rows);
        s.refresh().await.unwrap();
        assert!(s.assembly.state.market_needs_verification("123"));
        assert_eq!(s.account.positions["123"], half);
        assert_eq!(s.account.unresolved_orders.len(), 1);
    }
    {
        let mut m = h.remote.lock().unwrap();
        m.matches = Some(vec![
            newfill("match2"),
            newfill("match1"),
            newfill("match2"),
        ]);
        m.closed.get_mut(&hash).unwrap()["amountFilled"] = "1000000000000000000".into();
        m.rest_position = half + half;
        m.chain_position = m.rest_position;
        m.collateral = integer("4038000000000000000").unwrap();
    }
    for _ in 0..2 {
        s.refresh().await.unwrap();
        let d = s.assembly.state.records()["c-1"].details.as_ref().unwrap();
        assert_eq!(d.applied_settlement_ids.len(), 2);
        assert_eq!(s.account.positions["123"], half + half);
        assert_eq!(
            s.account.collateral,
            integer("4038000000000000000").unwrap()
        );
        assert!(!s.assembly.state.market_needs_verification("123"));
        assert!(s.account.unresolved_orders.is_empty());
        assert!(s.account.ready);
    }
}

#[tokio::test]
async fn online_history_matches_full_baseline_through_reactivation() {
    use super::super::account::history::HOT_WINDOW_NS;
    let (mut s, _dir, _) = settled_session().await;
    s.assembly
        .state
        .start_journal_sync(Duration::from_millis(50))
        .unwrap();
    let record = s.assembly.state.records()["c-1"].clone();
    let hash = record.order_hash.clone().unwrap();
    let now = record.updated_at_ns + HOT_WINDOW_NS + 1;
    let saved = s.account.clone();
    for step in 0..19 {
        s.account = saved.clone();
        s.account.updated_at_ns = now;
        match step {
            0 => s.account.updated_at_ns = now - 1,
            3 => {
                s.account.positions.insert("123".into(), U256::from(1));
            }
            5 => {
                s.account.dust_differences.insert("123".into(), 0.001);
            }
            7 => {
                s.account.unresolved_orders.insert(hash.clone(), 1);
            }
            9 => {
                s.account.external_failed.insert((hash.clone(), "x".into()));
            }
            11 => {
                Arc::make_mut(s.account.last_inventory_adjustment.as_mut().unwrap())
                    .target
                    .insert("123".into(), U256::from(1));
            }
            13 => {
                Arc::make_mut(s.account.last_inventory_adjustment.as_mut().unwrap())
                    .covered_settlements
                    .clear();
            }
            15 => s.account.updated_at_ns = now - 1,
            17 => {
                s.preparing.insert("123".into());
            }
            18 => {
                s.preparing.clear();
            }
            _ => {}
        }
        let before = s.assembly.state.archived_markets.clone();
        s.finish_refresh(vec![]).unwrap();
        let state = &mut s.assembly.state;
        let cold = step == 1 || (step > 0 && step % 2 == 0);
        assert_eq!(
            state.archived_markets.contains_key("123"),
            cold,
            "step {step}"
        );
        assert_eq!(
            state.market_activity.contains_key("123"),
            !cold,
            "step {step}"
        );
        assert_eq!(state.projected_records(false).count(), usize::from(!cold));
        assert_eq!(state.account_records().count(), 1);
        if step == 2 {
            assert!(Arc::ptr_eq(&before, &state.archived_markets));
        }
        assert!(state.checkpoint_outstanding());
        state.flush_journal().unwrap();
        let mut merged =
            serde_json::to_value(state.load_account_baseline().unwrap().unwrap()).unwrap();
        let full = serde_json::to_value(s.account.baseline(state, false).unwrap()).unwrap();
        assert_eq!(merged["schema_version"], if cold { 4 } else { 3 });
        merged["schema_version"] = json!(3);
        merged.as_object_mut().unwrap().remove("history");
        assert_eq!(merged, full, "step {step}");
    }
}

#[tokio::test]
async fn online_history_writer_freezes_one_revision_and_rechecks_next() {
    use super::super::account::history::HOT_WINDOW_NS;
    let (mut s, _dir, _) = settled_session().await;
    s.assembly
        .state
        .start_journal_sync(Duration::from_millis(50))
        .unwrap();
    let mut record = s.assembly.state.records()["c-1"].clone();
    s.account.updated_at_ns = record.updated_at_ns + HOT_WINDOW_NS + 1;
    let original =
        serde_json::to_value(s.account.baseline(&s.assembly.state, false).unwrap()).unwrap();
    s.finish_refresh(vec![]).unwrap();
    let entry = record
        .details
        .as_mut()
        .unwrap()
        .settlements
        .values_mut()
        .next()
        .unwrap();
    entry.revision += 1;
    s.assembly.state.append(&record).unwrap();
    assert!(s.assembly.state.archived_markets.is_empty());
    s.assembly.state.flush_journal().unwrap();
    let read = |s: &Session| {
        serde_json::to_value(s.assembly.state.load_account_baseline().unwrap().unwrap()).unwrap()
    };
    assert_eq!(read(&s)["orders"], original["orders"]);
    s.finish_refresh(vec![]).unwrap();
    s.assembly.state.flush_journal().unwrap();
    let current =
        serde_json::to_value(s.account.baseline(&s.assembly.state, false).unwrap()).unwrap();
    assert_ne!(current["orders"], original["orders"]);
    assert_eq!(read(&s)["orders"], current["orders"]);
}

#[tokio::test]
async fn online_history_reopens_all_markets_sharing_a_token() {
    use super::super::account::history::HOT_WINDOW_NS;
    let (mut s, _dir, _) = settled_session().await;
    let mut r = s.assembly.state.records()["c-1"].clone();
    s.account.updated_at_ns = r.updated_at_ns + HOT_WINDOW_NS + 1;
    r.client_order_id = "second".into();
    let h = format!("0x{:064x}", 812_397);
    r.order_hash = Some(h.clone());
    let d = r.details.as_mut().unwrap();
    d.intent.market_id = "124".into();
    for id in d.settlements.keys() {
        Arc::make_mut(s.account.last_inventory_adjustment.as_mut().unwrap())
            .covered_settlements
            .insert((h.clone(), id.clone()));
    }
    s.assembly.state.append(&r).unwrap();
    s.finish_refresh(vec![]).unwrap();
    assert_eq!(s.assembly.state.archived_markets.len(), 2);
    s.account.positions.insert("123".into(), U256::from(1));
    s.finish_refresh(vec![]).unwrap();
    assert!(s.assembly.state.archived_markets.is_empty());
    assert_eq!(s.assembly.state.projected_records(false).count(), 2);
}

#[tokio::test]
async fn online_history_query_keeps_cold_evidence_and_recovers_on_gap() {
    use super::super::{account::history::HOT_WINDOW_NS, inventory::InventoryRequest};
    let (mut session, _dir, _) = settled_session().await;
    let before = InventoryRequest::new(&session.account, &session.assembly.state).unwrap();
    session.account.updated_at_ns += HOT_WINDOW_NS + 1;
    session.finish_refresh(vec![]).unwrap();
    let state = &mut session.assembly.state;
    assert_eq!(state.recovery_records(false, false).count(), 0);
    assert_eq!(state.recovery_records(false, true).count(), 1);
    assert_eq!(state.recovery_records(true, false).count(), 1);
    let after = InventoryRequest::new(&session.account, state).unwrap();
    // 模拟请求在途时新增市场，验证已交给查询任务的视图不变。
    let mut r = state.records()["c-1"].clone();
    r.client_order_id = "new-market".into();
    r.order_hash = Some(format!("0x{:064x}", 7654321));
    let d = r.details.as_mut().unwrap();
    d.intent.market_id = "234".into();
    d.token_id = "7788".into();
    state.append(&r).unwrap();
    assert!(state.market_tokens.contains_key("234"));
    after.assert_equivalent(before);
}

#[tokio::test]
async fn mixed_contracts_keep_the_zero_balance_token_and_split_lookups() {
    let (mut session, _dir, submitted, success) = tests::capture_fixture();
    let h = harness(&mut session, submitted, Some(&success)).await;
    let amount = integer("25000000000000000").unwrap();
    h.remote.lock().unwrap().rebate = amount;
    session.account.positions.insert("789".into(), U256::ZERO);
    Arc::make_mut(&mut session.account.token_contracts)
        .insert("789".into(), alloy_primitives::Address::repeat_byte(0x34));
    session.refresh().await.unwrap();
    assert!(session.account.ready);
    assert_eq!(
        session.account.positions["123"],
        h.remote.lock().unwrap().chain_position
    );
    assert_eq!(session.account.positions["456"], amount);
    assert_eq!(session.account.positions["789"], U256::ZERO);
    assert_eq!(h.writes.load(Ordering::SeqCst), 0);
}
