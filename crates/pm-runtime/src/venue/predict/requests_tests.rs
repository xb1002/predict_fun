use super::super::super::{
    account_stream::{AccountStreamMessage, WalletEvent},
    common,
    execution_state::RecoveryStatus,
};
use super::*;
use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::sync::Semaphore;

#[derive(Default)]
struct Http {
    submit_blocked: AtomicBool,
    submit_unknown: AtomicBool,
    submit_limited: AtomicBool,
    insufficient_balance: AtomicBool,
    cancel_blocked: AtomicBool,
    cancel_limited: AtomicBool,
    cancel_unavailable: AtomicBool,
    get_blocked: AtomicBool,
    submits: AtomicUsize,
    batches: AtomicUsize,
    batch_partial: AtomicBool,
    cancels: AtomicUsize,
    gets: AtomicUsize,
    approval_reads: AtomicUsize,
    books: AtomicUsize,
    matching_disabled: AtomicBool,
    approval: Mutex<Option<U256>>,
    removal: Mutex<String>,
    identities: Mutex<Vec<(String, String)>>,
    payloads: Mutex<Vec<Value>>,
    lookup: Mutex<Option<Value>>,
}

struct Server {
    state: Arc<Http>,
    submit_gate: Arc<Semaphore>,
    cancel_gate: Arc<Semaphore>,
    get_gate: Arc<Semaphore>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn server(session: &mut Session) -> Server {
    let state = Arc::new(Http::default());
    *state.removal.lock().unwrap() = "rejected".into();
    let submit_gate = Arc::new(Semaphore::new(0));
    let cancel_gate = Arc::new(Semaphore::new(0));
    let get_gate = Arc::new(Semaphore::new(0));
    let sg = submit_gate.clone();
    let batch_gate = submit_gate.clone();
    let cg = cancel_gate.clone();
    let gg = get_gate.clone();
    let auth_gate = get_gate.clone();
    let app = Router::new()
        .route("/v1/auth/message", get(move |State(s): State<Arc<Http>>| {
            let gate = auth_gate.clone(); async move {
                s.gets.fetch_add(1, Ordering::SeqCst);
                if s.get_blocked.load(Ordering::SeqCst) { gate.acquire().await.unwrap().forget(); }
                Json(json!({"success":true,"data":{"message":"Please sign this message to log in. Fixture"}}))
            }
        }))
        .route("/v1/auth", post(|| async { Json(json!({"success":true,"data":{"token":"local-fixture-token"}})) }))
        .route("/v1/markets/{id}", get(move |Path(id): Path<u64>, State(s): State<Arc<Http>>| {
            let gate = gg.clone(); async move {
                s.gets.fetch_add(1, Ordering::SeqCst);
                if s.get_blocked.load(Ordering::SeqCst) { gate.acquire().await.unwrap().forget(); }
                Json(json!({"success":true,"data":{"id":id,"tradingStatus":if s.matching_disabled.load(Ordering::SeqCst) {"MATCHING_NOT_ENABLED"} else {"OPEN"},"feeRateBps":200,"decimalPrecision":2,
                    "isNegRisk":false,"isYieldBearing":false,"outcomes":[{"indexSet":1,"onChainId":(id*10+1).to_string()},
                    {"indexSet":2,"onChainId":(id*10+2).to_string()}]}}))
            }
        }))
        .route("/v1/markets/{id}/orderbook", get(|Path(id): Path<u64>, State(s): State<Arc<Http>>| async move {
            s.books.fetch_add(1, Ordering::SeqCst);
            Json(json!({"success":true,"data":{"marketId":id,"updateTimestampMs":pm_market_data::time::now_ns()/1_000_000,
                "asks":[[0.4,0.1]],"bids":[[0.35,0.1]]}}))
        }))
        .route("/v1/orders", get(|State(s): State<Arc<Http>>| async move {
            s.gets.fetch_add(1, Ordering::SeqCst);
            ([("ratelimit", r#""rpm";r=20;t=45"#)],Json(json!({"success":true,"data":[]})))
        }).post(move |State(s): State<Arc<Http>>, Json(body): Json<Value>| {
            let gate = sg.clone(); async move {
                use axum::response::IntoResponse;
                let hash = body["data"]["order"]["hash"].as_str().unwrap().to_owned();
                let id = body["data"]["order"]["salt"].as_str().unwrap().to_owned();
                s.identities.lock().unwrap().push((id.clone(), hash.clone()));
                s.payloads.lock().unwrap().push(body);
                s.submits.fetch_add(1, Ordering::SeqCst);
                if s.submit_blocked.load(Ordering::SeqCst) { gate.acquire().await.unwrap().forget(); }
                if s.submit_limited.load(Ordering::SeqCst) {
                    return (axum::http::StatusCode::TOO_MANY_REQUESTS, [("ratelimit",r#""rps";r=10;t=1, "rpm";r=0;t=32"#), ("ratelimit-reset","32")], "limited").into_response();
                }
                if s.submit_unknown.load(Ordering::SeqCst) {
                    return (axum::http::StatusCode::SERVICE_UNAVAILABLE, Json(json!({"success":false}))).into_response();
                }
        if s.insufficient_balance.load(Ordering::SeqCst) {
            return (axum::http::StatusCode::BAD_REQUEST, Json(json!({"success":false,"code":400,"error":"create_order_insufficient_collateral_balance"}))).into_response();
        }
                (axum::http::StatusCode::CREATED, Json(json!({"success":true,"data":{"code":"OK","orderId":id,"orderHash":hash}}))).into_response()
            }
        }))
        .route("/v1/orders/batch",post(move |State(s): State<Arc<Http>>,Json(body):Json<Value>| {
            let gate = batch_gate.clone(); async move {
            s.batches.fetch_add(1,Ordering::SeqCst);
            if s.submit_blocked.load(Ordering::SeqCst) { gate.acquire().await.unwrap().forget(); }
            let mut rows=Vec::new();
            let mut previous=0;
            for (i,order) in body["data"].as_array().unwrap().iter().enumerate(){
                if order["strategy"] == "MARKET" {
                    assert_eq!(order["isFillOrKill"],false);
                    assert_eq!(order["isMinAmountOut"],false);
                    assert_eq!(order["slippageBps"],"0");
                    assert!(order.get("isPostOnly").is_none());
                    s.payloads.lock().unwrap().push(order.clone());
                } else {
                    assert_eq!(order["isPostOnly"],true);
                    assert_eq!(order["strategy"],"LIMIT");
                }
                let hash=order["order"]["hash"].as_str().unwrap().to_string();
                let id=order["order"]["salt"].as_str().unwrap().to_string();
                assert!(id.parse::<u64>().unwrap()>previous);
                previous=id.parse().unwrap();
                if i==1 && s.batch_partial.load(Ordering::SeqCst) {
                    rows.push(json!({"status":"REJECTED","error":"create_order_insufficient_collateral_balance"}));
                } else {
                    s.identities.lock().unwrap().push((id.clone(),hash.clone()));
                    rows.push(json!({"status":"CREATED","orderId":id,"orderHash":hash}));
                }
            }
            Json(json!({"success":true,"data":rows}))
        }}))
        .route("/v1/orders/{hash}", get(|Path(hash): Path<String>, State(s): State<Arc<Http>>| async move {
            s.gets.fetch_add(1, Ordering::SeqCst);
            let Some(mut order) = s.lookup.lock().unwrap().clone() else {
                return (axum::http::StatusCode::NOT_FOUND, Json(json!({"success":false,"error":"not_found"})));
            };
            assert_eq!(hash, order["order"]["hash"]);
            if s.cancels.load(Ordering::SeqCst) > 0 {
                order["status"] = "CANCELLED".into();
            }
            (axum::http::StatusCode::OK, Json(json!({"success":true,"data":order})))
        }))
        .route("/v1/orders/remove", post(move |State(s): State<Arc<Http>>, Json(body): Json<Value>| {
            let gate = cg.clone(); async move {
                use axum::response::IntoResponse;
                s.cancels.fetch_add(1, Ordering::SeqCst);
                if s.cancel_unavailable.load(Ordering::SeqCst) {
                    return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                if s.cancel_limited.swap(false, Ordering::SeqCst) {
                    return (axum::http::StatusCode::TOO_MANY_REQUESTS, [("ratelimit-reset", "1")], "limited").into_response();
                }
                if s.cancel_blocked.load(Ordering::SeqCst) { gate.acquire().await.unwrap().forget(); }
                let mut value = json!({"success":true,"removed":[],"noop":[],"rejected":[]});
                if *s.removal.lock().unwrap()=="mixed" {
                    let ids=body["data"]["ids"].as_array().unwrap();
                    assert_eq!(ids.len(),5);
                    value=json!({"success":true,"removed":[ids[3],ids[0]],"noop":[ids[1],ids[3]],"rejected":[ids[2]]});
                }else{
                    value[s.removal.lock().unwrap().as_str()] = body["data"]["ids"].clone();
                }
                Json(value).into_response()
            }
        }))
        .route("/rpc", post(|State(s): State<Arc<Http>>, Json(body): Json<Value>| async move {
            assert_eq!(body["method"], "eth_call", "fixtures must not broadcast");
            s.approval_reads.fetch_add(1, Ordering::SeqCst);
            let cap = s.approval.lock().unwrap().unwrap_or(U256::MAX);
            Json(json!({"jsonrpc":"2.0","id":1,"result":format!("0x{cap:064x}")}))
        })).with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    session.rest = PredictRest::mock(url.clone());
    session.rpc = PredictRpc::mock(format!("{url}/rpc"), 56);
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Server {
        state,
        submit_gate,
        cancel_gate,
        get_gate,
        task,
    }
}

fn intent(session: &Session, market: &str, quantity: f64) -> (TradeIntent, MarketContext) {
    let mut intent = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap()
        .intent
        .clone();
    intent.market_id = market.into();
    intent.instrument_id = format!("yes-{market}");
    intent.limit_price = Some(0.4);
    intent.quantity = quantity;
    let now = pm_market_data::time::now_ns();
    let context = MarketContext {
        market_id: market.into(),
        symbol: "BTC".into(),
        yes_instrument_id: intent.instrument_id.clone(),
        no_instrument_id: format!("no-{market}"),
        start_ns: now - 1_000_000_000,
        expiry_ns: now + 600_000_000_000,
        strike: 100.,
        tick_size: Some(0.01),
        quantity_increment: Some(0.1),
        min_order_quantity: None,
    };
    (intent, context)
}

async fn until(session: &mut Session, condition: impl Fn(&Session) -> bool) -> Vec<OrderUpdate> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut updates = Vec::new();
        while !condition(session) {
            updates.extend(session.poll_requests().unwrap());
            tokio::task::yield_now().await;
        }
        updates
    })
    .await
    .expect("fixture progress blocked")
}

#[tokio::test]
async fn cancel_only_blocks_preparing_quotes_and_reconciliation_but_not_removal() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let (mut order, context) = intent(&session, "456", 2.6);
    order.post_only = true;
    let (_, immediate) = session.start_submit(&order, &context).unwrap();
    assert!(immediate.is_none());
    session.rest.clone().open_orders().await.unwrap();
    assert_eq!(
        session.submit_block_reason(true, "456"),
        Some("predict_rate_limit")
    );
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(updates[0].reason, "predict_rate_limit");
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
    let gets = server.state.gets.load(Ordering::SeqCst);
    assert!(
        session
            .rest
            .open_orders()
            .await
            .unwrap_err()
            .is::<RateLimited>()
    );
    assert_eq!(server.state.gets.load(Ordering::SeqCst), gets);
    session.last_refresh = Instant::now() - Duration::from_secs(61);
    session.poll().await.unwrap();
    assert!(session.recovery_task.is_none());
    session.cancel("c-1").await.unwrap();
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rate_limited_cancel_stays_pending_and_resumes_after_reset_without_a_tick() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.cancel_limited.store(true, Ordering::SeqCst);
    session.cancel("c-1").await.unwrap();
    let details = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap();
    assert!(details.pending_cancel);
    assert_eq!(
        details
            .execution_evidence
            .last_command
            .as_ref()
            .unwrap()
            .reason,
        "predict_rate_limit"
    );
    assert!(session.retry.due());
    tokio::time::sleep(Duration::from_millis(250)).await;
    session.poll().await.unwrap();
    assert!(session.requests.is_empty());
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_millis(800)).await;
    session.poll().await.unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn http_429_rejects_the_order_and_blocks_further_requests_without_losing_cancels() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.submit_limited.store(true, Ordering::SeqCst);
    let (order, context) = intent(&session, "456", 2.6);
    let (id, _) = session.start_submit(&order, &context).unwrap();
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert!(updates.iter().any(|u| u.client_order_id == id
        && u.status == OrderEventStatus::Rejected
        && u.reason == "predict_rate_limit"));
    assert_eq!(
        session.assembly.state.records()[&id].status,
        RecoveryStatus::Rejected
    );
    let (_, denied) = session.start_submit(&order, &context).unwrap();
    assert_eq!(denied.unwrap().reason, "predict_rate_limit");
    for _ in 0..3 {
        session.start_cancel("c-1").unwrap();
    }
    assert!(session.requests.is_empty());
    assert!(
        session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .pending_cancel
    );
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn maker_balance_rejection_waits_for_cash_evidence_across_prices_and_markets() {
    let (mut session, _dir, mut fill, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let _ = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    fill = maker_match(&server, fill, false);
    deliver(&mut session, fill.clone());

    server
        .state
        .insufficient_balance
        .store(true, Ordering::SeqCst);
    let (_, id) = start_maker(&mut session);
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert!(updates.iter().any(|u| u.client_order_id == id
        && u.status == OrderEventStatus::Rejected
        && u.reason == INSUFFICIENT_COLLATERAL));
    let (mut other, context) = intent(&session, "789", 5.);
    other.post_only = true;
    other.limit_price = Some(0.38);
    let (_, denied) = session.start_submit(&other, &context).unwrap();
    assert_eq!(denied.unwrap().reason, "predict_collateral_pending");
    assert_eq!(session.submit_block_reason(false, "456"), None);
    session.cancel("c-1").await.unwrap();
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 2);
    assert_eq!(
        session.submit_block_reason(true, "456"),
        Some("predict_collateral_pending")
    );

    fill["type"] = "orderTransactionSuccess".into();
    fill["fee"] = json!({"amountWei":"0","type":"SHARES"});
    deliver(&mut session, fill);
    assert_eq!(session.submit_block_reason(true, "456"), None);
    server
        .state
        .insufficient_balance
        .store(false, Ordering::SeqCst);
    let _ = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn maker_balance_rejection_rechecks_account_if_no_settlement_arrives() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server
        .state
        .insufficient_balance
        .store(true, Ordering::SeqCst);
    let _ = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    session.poll().await.unwrap();
    assert!(session.recovery_task.is_none());
    session.maker_balance_rejected_at = Some(Instant::now() - Duration::from_secs(3));
    session.poll().await.unwrap();
    assert!(session.recovery_task.is_some());
    session.recovery_task.take().unwrap().abort();
    session.finish_refresh(vec![]).unwrap();
    assert_eq!(session.submit_block_reason(true, "456"), None);
}

#[tokio::test]
async fn invalid_maker_price_is_distinct_from_transient_preparation_failure() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let (mut order, context) = intent(&session, "456", 2.6);
    order.post_only = true;
    order.limit_price = Some(0.401);
    session.start_submit(&order, &context).unwrap();
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].status, OrderEventStatus::Denied);
    assert_eq!(updates[0].reason, "preparation_expired_or_invalid");
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
}

fn start_maker(session: &mut Session) -> (pm_strategies::SelectedStrategy, String) {
    let (mut order, context) = intent(session, "456", 2.6);
    order.post_only = true;
    let mut strategy =
        pm_strategies::create_strategy(pm_strategies::SYMMETRIC_MAKER_V1, None).unwrap();
    let (id, immediate) = session.start_submit(&order, &context).unwrap();
    assert!(immediate.is_none());
    strategy.register_order(&id, &order).unwrap();
    (strategy, id)
}

fn maker_control(server: &Server, kind: &str) -> Value {
    let (id, hash) = server.state.identities.lock().unwrap()[0].clone();
    json!({"type":kind,"orderHash":hash,"orderId":id,"timestamp":pm_market_data::time::now_ns()/1_000_000,
        "details":{"marketId":456,"quoteType":"BID","quantity":"2.600","quantityFilled":"0.000"}})
}

#[tokio::test]
async fn restart_retires_only_prior_session_quotes_without_market_or_price() {
    use super::super::super::execution_state::{PredictExecutionState, PredictStateIdentity};
    let (mut original, dir, _, _) = super::super::tests::capture_fixture();
    let http = server(&mut original).await;
    let (_, id) = start_maker(&mut original);
    until(&mut original, |s| s.requests.is_empty()).await;
    deliver(&mut original, maker_control(&http, "orderAccepted"));
    original.finish_refresh(vec![]).unwrap();
    assert!(original.requests.is_empty());
    original.assembly.state.flush_journal().unwrap();
    let identity: PredictStateIdentity =
        serde_json::from_slice(&std::fs::read(dir.path().join("predict-execution.json")).unwrap())
            .unwrap();
    drop(original);

    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let http = server(&mut session).await;
    session.assembly.state = PredictExecutionState::open(dir.path(), &identity).unwrap();
    assert!(session.markets.is_empty());
    session.retire_restored_quotes().unwrap();
    assert!(
        session.assembly.state.records()[&id]
            .details
            .as_ref()
            .unwrap()
            .pending_cancel
    );
    session.finish_refresh(vec![]).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(http.state.cancels.load(Ordering::SeqCst), 1);
    assert!(
        !session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .pending_cancel
    );
}

#[tokio::test]
async fn retired_maker_preparation_never_reaches_the_exchange() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let (mut strategy, _) = start_maker(&mut session);
    session.sync_quotes(&mut strategy, true).unwrap();
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].status, OrderEventStatus::Denied);
    assert_eq!(updates[0].reason, "quote_retired_before_dispatch");
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn over_limit_preparation_does_not_block_the_opposite_quote() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let (mut order, context) = intent(&session, "123", 2.6);
    let now = pm_market_data::time::now_ns();
    let market = serde_json::from_value(json!({
        "market_id":"123", "slug":"btc", "category_id":"1", "start_ns":context.start_ns,
        "expiry_ns":context.expiry_ns, "yes_id":"yes-123", "no_id":"no-123",
        "price_feed_id":1,"symbol":"btc", "decimal_precision":2, "trading_enabled":true
    }))
    .unwrap();
    session.prepare_market(&market, now).await.unwrap();
    order.post_only = true;
    let mut strategy =
        pm_strategies::create_strategy(pm_strategies::SYMMETRIC_MAKER_V1, None).unwrap();
    let (yes, _) = session.start_submit(&order, &context).unwrap();
    strategy.register_order(&yes, &order).unwrap();
    order.outcome = Outcome::No;
    order.instrument_id = context.no_instrument_id.clone();
    let (no, _) = session.start_submit(&order, &context).unwrap();
    strategy.register_order(&no, &order).unwrap();

    let mut snapshot = session.snapshot(&context, now).unwrap();
    // 加上已在账本的 1.3 份和准备中的 2.6 份，YES 敞口超过 5 份。
    assert!((snapshot.pending_yes_qty - 3.9).abs() < 1e-9);
    assert_eq!(snapshot.pending_no_qty, 2.6);
    snapshot.yes_position_qty = 2.;
    let pm_strategies::SelectedStrategy::Maker(maker) = &mut strategy else {
        unreachable!()
    };
    maker.recheck_limits(&snapshot);
    session.sync_quotes(&mut strategy, false).unwrap();
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert!(
        updates
            .iter()
            .any(|u| u.client_order_id == yes && u.reason == "quote_retired_before_dispatch")
    );
    assert!(
        updates
            .iter()
            .any(|u| u.client_order_id == no && u.reason == "local_dispatched")
    );
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
    let snapshot = session.snapshot(&context, now).unwrap();
    assert_eq!(snapshot.pending_yes_qty, 1.3);
    assert_eq!(snapshot.pending_no_qty, 2.6);
}

#[tokio::test]
async fn provisional_buys_reserve_opposite_headroom_only_in_their_market() {
    let (mut session, _dir, mut fill, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let (mut order, ctx) = intent(&session, "456", 5.);
    order.post_only = true;
    order.outcome = Outcome::No;
    order.instrument_id = ctx.no_instrument_id.clone();
    session
        .account
        .positions
        .insert("4561".into(), U256::from(15_000_000_000_000_000_000u128));
    let (_, denied) = session.start_submit(&order, &ctx).unwrap();
    assert!(denied.is_none());
    until(&mut session, |s| s.requests.is_empty()).await;
    let (venue_id, hash) = server.state.identities.lock().unwrap()[0].clone();
    fill["orderHash"] = hash.into();
    fill["orderId"] = venue_id.into();
    fill["isMaker"] = true.into();
    fill["details"]["quantity"] = "5.000".into();
    fill["timestamp"] = (pm_market_data::time::now_ns() / 1_000_000).into();
    fill["fill"] = json!({"executedSizeWei":"5000000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"2000000000000000000"});
    assert_eq!(
        deliver(&mut session, fill.clone())[0].status,
        OrderEventStatus::Filled
    );
    let now = pm_market_data::time::now_ns();
    let mut maker =
        pm_strategies::SymmetricMakerV1Strategy::new(pm_strategies::SymmetricMakerV1Config {
            start_edge: 0.10,
            net_cap: 15.,
            ..Default::default()
        })
        .unwrap();
    let snapshot = session.snapshot(&ctx, now).unwrap();
    assert_eq!(
        (snapshot.yes_position_qty, snapshot.no_position_qty),
        (15., 5.)
    );
    assert_eq!(maker.recheck_limits(&snapshot), [15., -10.]);
    let (_, next) = intent(&session, "789", 5.);
    let snapshot = session
        .account
        .snapshot(
            &next,
            [U256::from(7891), U256::from(7892)],
            &session.assembly.state,
            now,
        )
        .unwrap();
    assert_eq!(maker.recheck_limits(&snapshot), [0., 0.]);
    fill["type"] = "orderTransactionSuccess".into();
    fill["fee"] = json!({"amountWei":"0","type":"SHARES"});
    deliver(&mut session, fill);
    let confirmed = session.snapshot(&ctx, now).unwrap();
    assert_eq!(maker.recheck_limits(&confirmed), [10., -10.]);
}

#[tokio::test]
async fn ladder_reprices_after_post_without_a_wallet_ack_and_releases_only_removed_prices() {
    use pm_contracts::Strategy;
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    *server.state.removal.lock().unwrap() = "removed".into();
    session.manual_cancels = true;
    session.account.collateral = integer("50000000000000000000").unwrap();
    session
        .account
        .recompute_available(&session.assembly.state)
        .unwrap();

    let (_, market) = intent(&session, "456", 5.);
    let mut ctx = common::context(0.45, 0.45);
    ctx.market.market_id = market.market_id.clone();
    ctx.market.yes_instrument_id = market.yes_instrument_id.clone();
    ctx.market.no_instrument_id = market.no_instrument_id.clone();
    ctx.pricing.market_id = market.market_id.clone();
    ctx.execution.market_id = market.market_id.clone();
    ctx.market.yes_bid = 0.35;
    ctx.market.yes_ask = 0.40;
    ctx.market.no_bid = 0.60;
    ctx.market.no_ask = 0.65;
    let mut strategy =
        pm_strategies::create_strategy(pm_strategies::SYMMETRIC_MAKER_V2, None).unwrap();
    let batch = strategy.decide(&ctx).unwrap();
    assert_eq!(batch.len(), 5);
    let mut ids = Vec::new();
    for order in &batch {
        let (id, immediate) = session.start_submit(order, &market).unwrap();
        assert!(immediate.is_none());
        strategy.register_order(&id, order).unwrap();
        ids.push(id);
    }
    until(&mut session, |_| {
        server.state.submits.load(Ordering::SeqCst) == 5
    })
    .await;
    // 先移出两档，再让其中一档在 POST 回来前恢复。
    for fair in [0.37, 0.38] {
        ctx.pricing.up_probability = fair;
        ctx.pricing.down_probability = 1. - fair;
        strategy.decide(&ctx).unwrap();
        session.sync_quotes(&mut strategy, false).unwrap();
    }
    assert!(ids.iter().all(|id| {
        !session.assembly.state.records()[id]
            .details
            .as_ref()
            .unwrap()
            .pending_cancel
    }));
    server.submit_gate.add_permits(5);
    let acks = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(acks.len(), 5);
    for update in &acks {
        assert_eq!(update.status, OrderEventStatus::Submitted);
        strategy.apply_order_update(update).unwrap();
        assert!(session.observe_quote_id(&mut strategy, update));
        assert!(!session.observe_quote_id(&mut strategy, update));
    }
    let next = strategy.decide(&ctx).unwrap();
    assert_eq!(strategy.cancel_orders(), [ids[0].clone()]);
    assert_eq!(
        next.iter()
            .filter(|q| q.outcome == Outcome::Yes)
            .map(|q| q.limit_price)
            .collect::<Vec<_>>(),
        [Some(0.31)]
    );
    session.sync_quotes(&mut strategy, false).unwrap();
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].reason, "removed");
    assert_eq!(session.inflight_counts("456"), [4, 0]);
    assert!(strategy.apply_order_update(&updates[0]).unwrap());
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(
        session
            .snapshot(&market, pm_market_data::time::now_ns())
            .unwrap()
            .pending_yes_qty,
        20.
    );
    ctx.pricing.up_probability = 0.45;
    ctx.pricing.down_probability = 0.55;
    assert_eq!(strategy.decide(&ctx).unwrap(), batch[..1]);
}

#[tokio::test]
async fn maker_removed_releases_before_wallet_ack_and_ignores_late_controls() {
    use pm_contracts::ManagedStrategy;
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    let initial = session.account.free_collateral;
    let (mut strategy, id) = start_maker(&mut session);
    for update in until(&mut session, |s| s.requests.is_empty()).await {
        strategy.on_order_update(&update).unwrap();
    }
    session.sync_quotes(&mut strategy, false).unwrap();
    assert!(session.requests.is_empty());
    let reserved = session.account.free_collateral;
    assert!(reserved < initial);
    session.sync_quotes(&mut strategy, true).unwrap();
    assert!(strategy.cancel_orders().is_empty());
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    let d = session.assembly.state.records()[&id]
        .details
        .as_ref()
        .unwrap();
    assert!(!d.pending_cancel && d.execution_evidence.accepted_source.is_none());
    assert_eq!(d.order_status, OrderEventStatus::Canceled);
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].reason, "removed");
    assert_eq!(
        session.drain_commands().last().unwrap().result,
        pm_contracts::ExecutionCommandResult::Succeeded
    );
    assert!(!session.cancel_backoff.contains_key(&id));
    assert!(session.last_refresh.elapsed() < Duration::from_secs(60));
    let canceled = maker_control(&server, "orderCancelled");
    assert_eq!(updates[0].status, OrderEventStatus::Canceled);
    assert_eq!(session.account.free_collateral, initial);
    assert!(deliver(&mut session, maker_control(&server, "orderAccepted")).is_empty());
    assert!(deliver(&mut session, canceled).is_empty());
    assert!(!session.cancel_backoff.contains_key(&id));
    assert_eq!(
        session.assembly.state.records()[&id].status,
        RecoveryStatus::Canceled
    );
}

#[tokio::test]
async fn maker_cancel_and_replacement_recover_with_foreground_or_background_sync() {
    for (replace, interval) in [(true, 0), (false, 0), (true, 50), (false, 50)] {
        let (mut session, dir, _, _) = super::super::tests::capture_fixture();
        session.config.journal_sync_interval_ms = interval;
        session.configure_journal().unwrap();
        let initial = session.assembly.state.journal_syncs;
        let server = server(&mut session).await;
        *server.state.removal.lock().unwrap() = "removed".into();
        let (_, id) = start_maker(&mut session);
        until(&mut session, |s| s.requests.is_empty()).await;
        session.start_cancel(&id).unwrap();
        let before = session.assembly.state.journal_syncs;
        let updates = until(&mut session, |s| s.requests.is_empty()).await;
        assert!(deliver(&mut session, maker_control(&server, "orderCancelled")).is_empty());
        assert_eq!(updates[0].status, OrderEventStatus::Canceled);
        assert_eq!(session.assembly.state.journal_syncs, before);
        let replacement = replace.then(|| start_maker(&mut session).1);
        session.flush_idle_controls().unwrap();
        if replace {
            assert_eq!(session.assembly.state.journal_syncs, before);
            session.wait_for_activity().await;
            let updates = session.poll().await.unwrap();
            assert_eq!(updates[0].reason, "local_dispatched");
        }
        if interval == 0 {
            assert_eq!(session.assembly.state.journal_syncs, before + 1);
        } else {
            session.assembly.state.flush_journal().unwrap();
            assert_eq!(session.assembly.state.journal_syncs, initial);
        }
        let identity = serde_json::from_slice(
            &std::fs::read(dir.path().join("predict-execution.json")).unwrap(),
        )
        .unwrap();
        drop(session);
        let reopened = super::super::super::execution_state::PredictExecutionState::open(
            dir.path(),
            &identity,
        )
        .unwrap();
        assert_eq!(reopened.records()[&id].status, RecoveryStatus::Canceled);
        if let Some(next) = replacement {
            assert!(reopened.records()[&next].order_hash.is_some());
        }
    }
}

#[tokio::test]
async fn retiring_during_post_cancels_on_receipt_and_buffers_early_wallet_cancel() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    server.state.cancel_blocked.store(true, Ordering::SeqCst);
    *server.state.removal.lock().unwrap() = "removed".into();
    let (mut strategy, id) = start_maker(&mut session);
    until(&mut session, |_| {
        server.state.submits.load(Ordering::SeqCst) == 1
    })
    .await;
    let reserved = session.account.free_collateral;
    session.assembly.state.enable_audit();
    session.last_refresh = Instant::now() - Duration::from_secs(10);
    for _ in 0..3 {
        session.sync_quotes(&mut strategy, true).unwrap();
    }
    assert_eq!(session.assembly.state.drain_audit().len(), 1);
    session.poll().await.unwrap();
    assert!(session.recovery_task.is_none());
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 0);
    server.submit_gate.add_permits(1);
    until(&mut session, |_| {
        server.state.cancels.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(deliver(&mut session, maker_control(&server, "orderCancelled")).is_empty());
    assert_eq!(session.account.free_collateral, reserved);
    session.sync_quotes(&mut strategy, false).unwrap();
    server.cancel_gate.add_permits(1);
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].status, OrderEventStatus::Canceled);
    assert_eq!(
        session.assembly.state.records()[&id].status,
        RecoveryStatus::Canceled
    );
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn maker_wallet_ack_can_cancel_and_finish_before_post_returns() {
    use pm_contracts::ManagedStrategy;
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    *server.state.removal.lock().unwrap() = "removed".into();
    let (mut strategy, id) = start_maker(&mut session);
    until(&mut session, |_| {
        server.state.submits.load(Ordering::SeqCst) == 1
    })
    .await;
    session.sync_quotes(&mut strategy, true).unwrap();
    for update in deliver(&mut session, maker_control(&server, "orderAccepted")) {
        strategy.on_order_update(&update).unwrap();
        session.sync_quotes(&mut strategy, false).unwrap();
    }
    let updates = until(&mut session, |s| {
        s.assembly.state.records()[&id].status == RecoveryStatus::Canceled
    })
    .await;
    assert!(deliver(&mut session, maker_control(&server, "orderCancelled")).is_empty());
    assert_eq!(updates[0].status, OrderEventStatus::Canceled);
    server.submit_gate.add_permits(1);
    assert!(
        until(&mut session, |s| s.requests.is_empty())
            .await
            .is_empty()
    );
    assert_eq!(
        session.assembly.state.records()[&id].status,
        RecoveryStatus::Canceled
    );
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn maker_post_rejection_clears_pending_cancel_without_dispatch() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    server.state.submit_limited.store(true, Ordering::SeqCst);
    let (mut strategy, id) = start_maker(&mut session);
    until(&mut session, |_| {
        server.state.submits.load(Ordering::SeqCst) == 1
    })
    .await;
    session.sync_quotes(&mut strategy, true).unwrap();
    server.submit_gate.add_permits(1);
    let updates = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(updates[0].status, OrderEventStatus::Rejected);
    assert!(
        !session.assembly.state.records()[&id]
            .details
            .as_ref()
            .unwrap()
            .pending_cancel
    );
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn maker_missing_order_id_falls_back_to_recovery_without_sending_cancel() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.submit_unknown.store(true, Ordering::SeqCst);
    let (mut strategy, id) = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    let reserved = session.account.free_collateral;
    session.sync_quotes(&mut strategy, true).unwrap();
    let mut record = session.assembly.state.records()[&id].clone();
    let d = record.details.as_mut().unwrap();
    assert!(d.pending_cancel && d.order_id.is_none());
    d.created_at_ns -= 3_000_000_000;
    session.assembly.state.append(&record).unwrap();
    session.last_refresh = Instant::now() - Duration::from_secs(10);
    session.poll().await.unwrap();
    assert!(session.recovery_task.is_some());
    assert_eq!(session.account.free_collateral, reserved);
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn maker_wallet_rejection_wins_over_in_flight_cancel_response() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.cancel_blocked.store(true, Ordering::SeqCst);
    *server.state.removal.lock().unwrap() = "removed".into();
    let (mut strategy, id) = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    session.sync_quotes(&mut strategy, true).unwrap();
    until(&mut session, |_| {
        server.state.cancels.load(Ordering::SeqCst) == 1
    })
    .await;
    let mut rejection = maker_control(&server, "orderNotAccepted");
    rejection["reason"] = "rejectedPostOnly".into();
    assert_eq!(
        deliver(&mut session, rejection)[0].status,
        OrderEventStatus::Rejected
    );
    server.cancel_gate.add_permits(1);
    assert!(
        until(&mut session, |s| s.requests.is_empty())
            .await
            .is_empty()
    );
    assert!(deliver(&mut session, maker_control(&server, "orderAccepted")).is_empty());
    assert_eq!(
        session.assembly.state.records()[&id].status,
        RecoveryStatus::Rejected
    );
    assert!(!session.cancel_backoff.contains_key(&id));
}

fn maker_match(server: &Server, mut event: Value, half: bool) -> Value {
    let (venue_id, hash) = server.state.identities.lock().unwrap()[0].clone();
    event["orderHash"] = hash.into();
    event["orderId"] = venue_id.into();
    event["isMaker"] = true.into();
    event["details"]["quantity"] = "2.600".into();
    event["timestamp"] = (pm_market_data::time::now_ns() / 1_000_000).into();
    let shares = if half {
        1_300_000_000_000_000_000u64
    } else {
        2_600_000_000_000_000_000u64
    };
    event["fill"] = json!({"executedSizeWei":shares.to_string(),"executedPriceWei":"400000000000000000","executedValueWei":(shares*2/5).to_string()});
    event
}

#[tokio::test]
async fn failed_full_maker_fill_reopens_and_cancels_without_a_strategy_slot() {
    use pm_contracts::ManagedStrategy;
    let (mut session, _dir, mut fill, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let (mut strategy, id) = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    fill = maker_match(&server, fill, false);
    let venue_id = fill["orderId"].as_str().unwrap().to_owned();
    let submitted = deliver(&mut session, fill.clone());
    assert_eq!(submitted[0].status, OrderEventStatus::Filled);
    strategy.on_order_update(&submitted[0]).unwrap();
    let mut projected = session.ledgers.clone();
    let (_, ctx) = intent(&session, "456", 2.6);
    let cost = session
        .snapshot(&ctx, pm_market_data::time::now_ns())
        .unwrap()
        .unpaired_max_cost;
    assert!((cost.unwrap() - 0.4).abs() < 1e-10);
    fill["type"] = "orderTransactionFailed".into();
    fill.as_object_mut().unwrap().remove("isMaker");
    session.account_stream = Some(AccountStream::mock(vec![AccountStreamMessage::Event(
        WalletEvent::parse(fill.clone()).unwrap(),
    )]));
    let updates = session.poll().await.unwrap();
    assert_eq!(updates[0].status, OrderEventStatus::Accepted);
    strategy.on_order_update(&updates[0]).unwrap();
    let record = &session.assembly.state.records()[&id];
    let details = record.details.as_ref().unwrap();
    assert!(details.pending_cancel);
    assert_eq!(details.order_id.as_ref(), Some(&venue_id));
    Session::project_order(&mut projected, &session.cancel_policy, true, record).unwrap();
    assert!(projected["456"].cancel_due(&id, i64::MAX));
    let snapshot = session
        .snapshot(&ctx, pm_market_data::time::now_ns())
        .unwrap();
    assert_eq!(
        (
            snapshot.yes_position_qty,
            snapshot.pending_yes_qty,
            snapshot.rollback_no_qty
        ),
        (0., 2.6, 0.)
    );
    assert_eq!(snapshot.unpaired_max_cost, None);
    assert!(deliver(&mut session, fill).is_empty());
    session.sync_quotes(&mut strategy, true).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn maker_late_fill_after_removed_is_booked_once_without_reopening() {
    let (mut session, _dir, mut fill, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    let (mut strategy, id) = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    session.sync_quotes(&mut strategy, true).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    fill = maker_match(&server, fill, false);
    let updates = deliver(&mut session, fill.clone());
    assert_eq!(updates[0].status, OrderEventStatus::Canceled);
    assert!(updates[0].filled_quantity > 0.);
    let position = session.account.positions["4561"];
    assert!(position > U256::ZERO);
    let (_, ctx) = intent(&session, "456", 2.6);
    let snapshot = session
        .snapshot(&ctx, pm_market_data::time::now_ns())
        .unwrap();
    assert!((snapshot.unpaired_max_cost.unwrap() - 0.4).abs() < 1e-10);
    assert!(deliver(&mut session, maker_control(&server, "orderCancelled")).is_empty());
    assert!(deliver(&mut session, maker_control(&server, "orderAccepted")).is_empty());
    assert!(deliver(&mut session, fill).is_empty());
    assert_eq!(session.account.positions["4561"], position);
    assert!(!session.cancel_backoff.contains_key(&id));
    assert_eq!(
        session.ledgers["456"].orders()[&id].status,
        OrderEventStatus::Canceled
    );
}

#[tokio::test]
async fn maker_replacement_retires_on_late_fill_only_in_its_own_market() {
    use pm_contracts::ManagedStrategy;
    let (mut session, _dir, mut fill, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    let (mut order, ctx) = intent(&session, "456", 2.6);
    order.post_only = true;
    let mut strategy = pm_strategies::SelectedStrategy::Maker(
        pm_strategies::SymmetricMakerV1Strategy::new(pm_strategies::SymmetricMakerV1Config {
            net_cap: 2.6,
            order_quantity: 2.6,
            ..Default::default()
        })
        .unwrap(),
    );
    let (old, _) = session.start_submit(&order, &ctx).unwrap();
    strategy.register_order(&old, &order).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    session.sync_quotes(&mut strategy, true).unwrap();
    let removed = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(removed.len(), 1);
    strategy.on_order_update(&removed[0]).unwrap();
    let now = pm_market_data::time::now_ns();
    assert_eq!(session.snapshot(&ctx, now).unwrap().pending_yes_qty, 0.);
    let (new, denied) = session.start_submit(&order, &ctx).unwrap();
    assert!(denied.is_none());
    strategy.register_order(&new, &order).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 2);
    // 旧单的撤单和入簿回报均晚于补单，不能释放补单或用累计量代替逐笔成交。
    let mut cancel = maker_control(&server, "orderCancelled");
    cancel["details"]["quantityFilled"] = "1.300".into();
    assert!(deliver(&mut session, cancel).is_empty());
    assert!(session.last_refresh.elapsed() >= Duration::from_secs(60));
    assert!(deliver(&mut session, maker_control(&server, "orderAccepted")).is_empty());
    let snapshot = session.snapshot(&ctx, now).unwrap();
    assert_eq!(
        (snapshot.pending_yes_qty, snapshot.yes_position_qty),
        (2.6, 0.)
    );
    fill = maker_match(&server, fill, true);
    let late = deliver(&mut session, fill.clone());
    assert_eq!(late[0].client_order_id, old);
    assert_eq!(late[0].status, OrderEventStatus::Canceled);
    strategy.on_order_update(&late[0]).unwrap();
    let snapshot = session.snapshot(&ctx, now).unwrap();
    assert_eq!(
        (snapshot.yes_position_qty, snapshot.pending_yes_qty),
        (1.3, 2.6)
    );
    let pm_strategies::SelectedStrategy::Maker(maker) = &mut strategy else {
        unreachable!()
    };
    maker.recheck_limits(&snapshot);
    assert_eq!(maker.retiring_orders().next().unwrap().client_order_id, new);
    session.sync_quotes(&mut strategy, false).unwrap();
    let withdrawn = until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(withdrawn[0].client_order_id, new);
    assert!(deliver(&mut session, fill.clone()).is_empty());
    fill["type"] = "orderTransactionSuccess".into();
    fill["fee"] = json!({"amountWei":"0","type":"SHARES"});
    deliver(&mut session, fill.clone());
    assert!(deliver(&mut session, fill).is_empty());
    let snapshot = session.snapshot(&ctx, now).unwrap();
    assert_eq!(
        (snapshot.yes_position_qty, snapshot.pending_yes_qty),
        (1.3, 0.)
    );
    let (_, other) = intent(&session, "789", 2.6);
    let independent = session
        .account
        .snapshot(
            &other,
            [U256::from(7891), U256::from(7892)],
            &session.assembly.state,
            now,
        )
        .unwrap();
    assert_eq!(
        (independent.yes_position_qty, independent.pending_yes_qty),
        (0., 0.)
    );
}

#[tokio::test]
async fn late_match_is_booked_even_if_replacement_spent_available_collateral() {
    let (mut session, _dir, fill, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    // 初始订单预留 1.2506，余下 1.7494 足够挂一笔 1.04 的报价。
    session.account.collateral = U256::from(3_000_000_000_000_000_000u64);
    session
        .account
        .recompute_available(&session.assembly.state)
        .unwrap();
    let (_, id) = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(
        session.cancel(&id).await.unwrap().unwrap().status,
        OrderEventStatus::Canceled
    );
    let (_, replacement) = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    let late = deliver(&mut session, maker_match(&server, fill, false));
    assert_eq!(late[0].filled_quantity, 2.6);
    assert_eq!(session.account.free_collateral, 0.);
    assert!(!session.ready(pm_market_data::time::now_ns()));
    session.cancel(&replacement).await.unwrap().unwrap();
    assert!((session.account.free_collateral - 0.7094).abs() < 1e-9);
    assert!(!session.ready(pm_market_data::time::now_ns()));
}

#[tokio::test]
async fn maker_full_match_then_removed_then_failed_does_not_reopen() {
    let (mut session, _dir, mut fill, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    server.state.cancel_blocked.store(true, Ordering::SeqCst);
    let (_, id) = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;
    session.start_cancel(&id).unwrap();
    until(&mut session, |_| {
        server.state.cancels.load(Ordering::SeqCst) == 1
    })
    .await;
    fill = maker_match(&server, fill, false);
    assert_eq!(
        deliver(&mut session, fill.clone())[0].status,
        OrderEventStatus::Filled
    );
    server.cancel_gate.add_permits(1);
    assert!(
        until(&mut session, |s| s.requests.is_empty())
            .await
            .is_empty()
    );
    assert_eq!(
        session.assembly.state.records()[&id].status,
        RecoveryStatus::Filled
    );
    fill["type"] = "orderTransactionFailed".into();
    fill.as_object_mut().unwrap().remove("isMaker");
    let rollback = deliver(&mut session, fill.clone());
    assert_eq!(rollback[0].status, OrderEventStatus::Canceled);
    assert_eq!(rollback[0].filled_quantity, 0.);
    assert_eq!(
        session.ledgers["456"].orders()[&id].status,
        OrderEventStatus::Canceled
    );
    assert!(
        !session.assembly.state.records()[&id]
            .details
            .as_ref()
            .unwrap()
            .pending_cancel
    );
    assert!(deliver(&mut session, fill).is_empty());
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn maker_ambiguous_removal_does_not_free_the_quote() {
    for response in ["noop", "rejected", "unknown"] {
        let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
        let server = server(&mut session).await;
        *server.state.removal.lock().unwrap() = response.into();
        let (_, id) = start_maker(&mut session);
        until(&mut session, |s| s.requests.is_empty()).await;
        let reserved = session.account.free_collateral;
        session.start_cancel(&id).unwrap();
        assert!(
            until(&mut session, |s| s.requests.is_empty())
                .await
                .is_empty()
        );
        assert!(deliver(&mut session, maker_control(&server, "orderCancelled")).is_empty());
        assert_eq!(session.account.free_collateral, reserved);
        assert!(
            session.assembly.state.records()[&id]
                .details
                .as_ref()
                .unwrap()
                .pending_cancel
        );
    }
}

#[tokio::test]
async fn actual_start_submit_waits_for_business_ack_and_merges_fill_before_http() {
    let (mut session, _dir, mut submitted, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    let (intent, context) = intent(&session, "456", 2.6);
    let (id, update) = session.start_submit(&intent, &context).unwrap();
    assert!(update.is_none());
    until(&mut session, |_| {
        server.state.submits.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(
        session.ledgers["456"].orders()[&id]
            .acknowledged_ns
            .is_none()
    );
    assert_eq!(
        session.ledgers["456"].orders()[&id].status,
        OrderEventStatus::Submitted
    );
    let (venue_id, hash) = server.state.identities.lock().unwrap()[0].clone();
    submitted["orderHash"] = hash.into();
    submitted["orderId"] = venue_id.into();
    submitted["settlementId"] = "before-http".into();
    submitted["fill"] = json!({"executedSizeWei":"1300000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"520000000000000000"});
    session.account_stream = Some(AccountStream::mock(vec![AccountStreamMessage::Event(
        WalletEvent::parse(submitted).unwrap(),
    )]));
    let events = session.poll().await.unwrap();
    assert_eq!(events[0].status, OrderEventStatus::PartiallyFilled);
    assert!(
        session.ledgers["456"].orders()[&id]
            .acknowledged_ns
            .is_some()
    );
    assert_eq!(server.submit_gate.available_permits(), 0);
    assert!(deliver(&mut session, maker_control(&server, "orderAccepted")).is_empty());
    server.submit_gate.add_permits(1);
    assert!(
        until(&mut session, |s| s.requests.is_empty())
            .await
            .is_empty()
    );
    let record = &session.assembly.state.records()[&id];
    assert_eq!(
        record
            .details
            .as_ref()
            .unwrap()
            .execution_evidence
            .accepted_source
            .as_deref(),
        Some("execution_fact")
    );
    assert_eq!(
        record.details.as_ref().unwrap().order_status,
        OrderEventStatus::PartiallyFilled
    );
    assert_eq!(
        session.ledgers["456"].orders()[&id].filled,
        super::super::super::account::units(session.account.positions["4561"]).unwrap()
    );
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn receipt_alone_is_not_ack_and_rejection_is_separate() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let _server = server(&mut session).await;
    let (intent, context) = intent(&session, "456", 2.6);
    let (id, _) = session.start_submit(&intent, &context).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    let d = session.assembly.state.records()[&id]
        .details
        .as_ref()
        .unwrap();
    assert!(d.order_id.is_some());
    assert!(d.execution_evidence.accepted_source.is_none());
    assert!(
        session.ledgers["456"].orders()[&id]
            .acknowledged_ns
            .is_none()
    );
    let event = json!({"type":"orderNotAccepted","orderHash":session.assembly.state.records()[&id].order_hash,
        "orderId":d.order_id,"timestamp":1794050000000i64,"reason":"rejectedPostOnly"});
    let update = session
        .apply_execution_event(&WalletEvent::parse(event).unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(update.status, OrderEventStatus::Rejected);
    assert_eq!(update.reason, "rejectedPostOnly");
    assert!(
        session.ledgers["456"].orders()[&id]
            .acknowledged_ns
            .is_none()
    );
}

#[tokio::test]
async fn slow_cancel_and_dense_poll_keep_other_market_and_fills_live() {
    let (mut session, _dir, submitted, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.cancel_blocked.store(true, Ordering::SeqCst);
    session.cancel_policy.cancel_retry_interval_ms = 1;
    session.assembly.state.enable_audit();
    session.start_cancel("c-1").unwrap();
    let writes = session.assembly.state.drain_audit();
    assert_eq!(writes.len(), 1);
    let saved = writes[0].details.as_ref().unwrap();
    assert!(saved.pending_cancel);
    assert_eq!(saved.execution_evidence.cancel_attempts, 1);
    until(&mut session, |_| {
        server.state.cancels.load(Ordering::SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    for _ in 0..100 {
        session.poll().await.unwrap();
        session.start_cancel("c-1").unwrap();
    }
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(session.ledgers["123"].orders()["c-1"].cancel_attempts, 1);
    let (intent, context) = intent(&session, "456", 2.6);
    let (id, _) = session.start_submit(&intent, &context).unwrap();
    until(&mut session, |s| {
        s.assembly
            .state
            .records()
            .get(&id)
            .and_then(|r| r.details.as_ref())
            .is_some_and(|d| d.order_id.is_some())
    })
    .await;
    session.account_stream = Some(AccountStream::mock(vec![AccountStreamMessage::Event(
        WalletEvent::parse(submitted).unwrap(),
    )]));
    session.poll().await.unwrap();
    assert!(session.account.positions["123"] > U256::ZERO);
    assert!(session.ready(pm_market_data::time::now_ns()));
    assert_eq!(server.cancel_gate.available_permits(), 0);
    server.cancel_gate.add_permits(1);
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(
        session.assembly.state.records()["c-1"].status,
        RecoveryStatus::Filled
    );
    assert!(session.ledgers["123"].due_cancels(i64::MAX).is_empty());
    let events = session.drain_commands();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].reason, "locked");
}

#[tokio::test]
async fn blocked_binance_backfill_keeps_cancels_and_wallet_fills_live() {
    use super::super::super::runner::backfill_bars;
    let (mut session, dir, submitted, _) = super::super::tests::capture_fixture();
    let http = server(&mut session).await;
    let (mut strategy, _) = start_maker(&mut session);
    until(&mut session, |s| s.requests.is_empty()).await;

    let gate = Arc::new(Semaphore::new(0));
    let blocked = gate.clone();
    let (started, mut request) = tokio::sync::mpsc::channel(1);
    let app = Router::new().route(
        "/api/v3/klines",
        get(
            move |axum::extract::Query(q): axum::extract::Query<BTreeMap<String, String>>| {
                let (blocked, started) = (blocked.clone(), started.clone());
                async move {
                    let end: i64 = q["endTime"].parse().unwrap();
                    if q["startTime"] == q["endTime"] {
                        return if q["limit"] == "1000" {
                            Json(json!([]))
                        } else {
                            Json(json!([[end, "1", "1", "1", "1", "1", end + 999]]))
                        };
                    }
                    started.send(()).await.unwrap();
                    blocked.acquire().await.unwrap().forget();
                    Json(json!([[end - 1000, "1", "1", "1", "1", "1", end - 1]]))
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut data: Value =
        serde_json::from_str(include_str!("../../../../../configs/data.json")).unwrap();
    data["binance"]["restUrl"] = format!("http://{}", listener.local_addr().unwrap()).into();
    let path = dir.path().join("data.json");
    std::fs::write(&path, data.to_string()).unwrap();
    let config = serde_json::from_value(json!({"venue":"predict","symbol":"btc","dataConfig":path,
        "rvArtifact":"unused","pricingArtifact":"unused","modelKind":"har_fhs"}))
    .unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    session.sync_quotes(&mut strategy, true).unwrap();
    let mut backfill = tokio::task::JoinSet::new();
    backfill.spawn(backfill_bars(config, 2, Some(0), false));
    tokio::select! {
        _ = request.recv() => {}
        result = backfill.join_next() => panic!("backfill ended early: {result:?}"),
    }
    session.account_stream = Some(AccountStream::mock(vec![AccountStreamMessage::Event(
        WalletEvent::parse(submitted).unwrap(),
    )]));
    session.poll().await.unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    assert!(session.account.positions["123"] > U256::ZERO);
    assert_eq!(http.state.cancels.load(Ordering::SeqCst), 1);
    assert!(backfill.try_join_next().is_none());
    gate.add_permits(1);
    let (bars, _) = backfill.join_next().await.unwrap().unwrap().unwrap();
    assert_eq!(bars.len(), 2);
    task.abort();
}

#[tokio::test]
async fn slow_get_and_bounded_queue_do_not_block_account_events() {
    let (mut session, _dir, submitted, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.get_blocked.store(true, Ordering::SeqCst);
    let (intent, context) = intent(&session, "456", 2.6);
    for _ in 0..MAX_REQUESTS {
        assert!(session.start_submit(&intent, &context).unwrap().1.is_none());
    }
    let (denied_id, denied) = session.start_submit(&intent, &context).unwrap();
    assert_eq!(denied.unwrap().reason, "request_queue_full");
    assert_eq!(session.requests.len(), MAX_REQUESTS);
    assert_eq!(
        session.assembly.state.records()[&denied_id]
            .details
            .as_ref()
            .unwrap()
            .order_status,
        OrderEventStatus::Denied
    );
    session.account_stream = Some(AccountStream::mock(vec![AccountStreamMessage::Event(
        WalletEvent::parse(submitted).unwrap(),
    )]));
    session.poll().await.unwrap();
    assert!(session.account.positions["123"] > U256::ZERO);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
    assert_eq!(server.get_gate.available_permits(), 0);
    session.closing = true;
    server.get_gate.add_permits(MAX_REQUESTS);
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn competing_preparations_recheck_balance_and_finite_permission_before_send() {
    for finite_permission in [false, true] {
        let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
        let server = server(&mut session).await;
        if finite_permission {
            *server.state.approval.lock().unwrap() = Some(U256::from(4_000_000_000_000_000_000u64));
        }
        let (intent, context) = intent(&session, "456", 6.0);
        if finite_permission {
            session.account.collateral = U256::from(100u64) * U256::from(10u64).pow(U256::from(18));
            session
                .account
                .recompute_available(&session.assembly.state)
                .unwrap();
        }
        let (first, _) = session.start_submit(&intent, &context).unwrap();
        let (second, _) = session.start_submit(&intent, &context).unwrap();
        let updates = until(&mut session, |s| s.requests.is_empty()).await;
        assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
        assert_eq!(
            updates
                .iter()
                .filter(|u| u.status == OrderEventStatus::Denied)
                .count(),
            1
        );
        assert!(session.account.free_collateral >= 0.);
        assert_ne!(
            session.assembly.state.records()[&first].status == RecoveryStatus::Unknown,
            session.assembly.state.records()[&second].status == RecoveryStatus::Unknown
        );
    }
}

#[tokio::test]
async fn instrument_refresh_reuses_unchanged_metadata_and_discards_late_response() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let now = pm_market_data::time::now_ns();
    let mut m: PredictMarket = serde_json::from_value(json!({
        "market_id":"456", "slug":"btc", "category_id":"1", "start_ns":now,
        "expiry_ns":now+300_000_000_000i64, "yes_id":"yes-456", "no_id":"no-456",
        "price_feed_id":1,"symbol":"btc", "decimal_precision":2, "trading_enabled":true
    }))
    .unwrap();
    server.state.get_blocked.store(true, Ordering::SeqCst);
    session.start_prepare_market(&m).unwrap();
    session.start_prepare_market(&m).unwrap();
    until(&mut session, |_| {
        server.state.gets.load(Ordering::SeqCst) == 1
    })
    .await;
    m.yes_id = "new-yes".into();
    server.state.get_blocked.store(false, Ordering::SeqCst);
    session.start_prepare_market(&m).unwrap();
    until(&mut session, |s| s.markets.contains_key("456")).await;
    server.get_gate.add_permits(1);
    until(&mut session, |s| s.requests.is_empty()).await;
    assert!(session.markets["456"].matches_instruments("new-yes", "no-456", m.expiry_ns));
    assert!(
        !session
            .wallet
            .permission_snapshot(&session.assembly.state)
            .unwrap()
            .is_empty()
    );
    session.start_prepare_market(&m).unwrap();
    assert!(session.requests.is_empty());
    assert_eq!(server.state.gets.load(Ordering::SeqCst), 2);
}

async fn warm_maker_market(session: &mut Session, context: &MarketContext) {
    let market = serde_json::from_value(json!({
        "market_id":"456","slug":"btc","category_id":"1","start_ns":context.start_ns,
        "expiry_ns":context.expiry_ns,"yes_id":"yes-456","no_id":"no-456",
        "price_feed_id":1,"symbol":"btc","decimal_precision":2,"trading_enabled":true
    }))
    .unwrap();
    session.start_prepare_market(&market).unwrap();
    until(session, |s| s.requests.is_empty()).await;
    assert!(session.market_ready("456"));
}

#[tokio::test]
async fn maker_prepares_buy_permission_once_for_both_outcomes() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let (mut order, context) = intent(&session, "456", 2.6);
    warm_maker_market(&mut session, &context).await;
    assert_eq!(server.state.approval_reads.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
    order.post_only = true;
    session.start_submit(&order, &context).unwrap();
    order.outcome = Outcome::No;
    order.instrument_id = context.no_instrument_id.clone();
    session.start_submit(&order, &context).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.approval_reads.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn warm_maker_rechecks_before_starting_http_in_the_same_turn() -> Result<()> {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    s.rest.enable_maker_http(&s.config)?;
    s.enable_ladder();
    let (mut order, context) = intent(&s, "456", 2.6);
    order.post_only = true;
    order.reason = pm_strategies::SYMMETRIC_MAKER_V2.into();
    warm_maker_market(&mut s, &context).await;
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("ratelimit", r#""rps";r=9;t=20, "rpm";r=24;t=40"#.parse()?);
    s.rest.limits.observe(Route::Submit, &headers, false)?;
    let before = s.account.free_collateral;
    for retire in [true, false] {
        let (id, denied) = s.start_submit(&order, &context)?;
        assert!(denied.is_none() && s.has_prepared_quotes() && s.requests.is_empty());
        if retire {
            s.expire_preparing("456");
        }
        s.dispatch_ladder(|_| Some((if retire { i64::MAX } else { 0 }, 1)))?;
        let updates = s.poll().await?;
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].client_order_id, id);
        assert_eq!(updates[0].reason, "quote_retired_before_dispatch");
        assert_eq!(s.account.free_collateral, before);
    }
    let (id, denied) = s.start_submit(&order, &context)?;
    assert!(denied.is_none() && s.has_prepared_quotes() && s.requests.is_empty());
    assert_eq!(s.rest.limits.submit_capacity(5), 4);
    s.dispatch_ladder(|_| Some((i64::MAX, 1)))?;
    // 当前线程尚未让出，预留已入账且 HTTP 已消耗一个令牌。
    assert!(s.assembly.state.records()[&id].order_hash.is_some());
    assert!(s.account.free_collateral < before);
    assert_eq!(s.rest.limits.submit_capacity(5), 3);
    assert_eq!(s.pending_submit_batches, 1);
    until(&mut s, |s| s.requests.is_empty()).await;
    assert_eq!(s.pending_submit_batches, 0);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn warm_maker_rechecks_permission_and_falls_back_on_cache_miss() -> Result<()> {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    s.enable_ladder();
    s.config.allow_approval_transactions = false;
    let (mut order, context) = intent(&s, "456", 2.6);
    order.post_only = true;
    order.reason = pm_strategies::SYMMETRIC_MAKER_V2.into();
    warm_maker_market(&mut s, &context).await;
    let (id, denied) = s.start_submit(&order, &context)?;
    assert!(denied.is_none() && s.has_prepared_quotes());
    s.wallet.invalidate_approvals()?;
    s.dispatch_ladder(|_| Some((i64::MAX, 1)))?;
    let updates = s.poll().await?;
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].client_order_id, id);
    assert_eq!(updates[0].reason, "permission_missing_or_pending");
    let (_, denied) = s.start_submit(&order, &context)?;
    assert!(denied.is_none() && !s.has_prepared_quotes() && !s.requests.is_empty());
    until(&mut s, |s| s.requests.is_empty()).await;
    assert!(s.has_prepared_quotes());
    assert_eq!(server.state.approval_reads.load(Ordering::SeqCst), 2);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn accepted_and_immediate_cancel_share_one_sync_and_reopen_with_both_facts() {
    use super::super::super::execution_state::PredictExecutionState;
    let (mut session, dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    session.use_external_cancel_trigger();
    let (intent, context) = intent(&session, "456", 2.6);
    let (id, _) = session.start_submit(&intent, &context).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    let record = &session.assembly.state.records()[&id];
    let event = json!({"type":"orderAccepted","orderHash":record.order_hash,
        "orderId":record.details.as_ref().unwrap().order_id,"timestamp":pm_market_data::time::now_ns()/1_000_000});
    let before = session.assembly.state.journal_syncs;
    assert_eq!(
        deliver(&mut session, event)[0].status,
        OrderEventStatus::Accepted
    );
    assert_eq!(session.assembly.state.journal_syncs, before);
    session.start_cancel(&id).unwrap();
    assert_eq!(session.assembly.state.journal_syncs, before + 1);
    let identity =
        serde_json::from_slice(&std::fs::read(dir.path().join("predict-execution.json")).unwrap())
            .unwrap();
    drop(session);
    let reopened = PredictExecutionState::open(dir.path(), &identity).unwrap();
    let d = reopened.records()[&id].details.as_ref().unwrap();
    assert_eq!(
        d.execution_evidence.accepted_source.as_deref(),
        Some("wallet_order_accepted")
    );
    assert!(d.pending_cancel);
    assert_eq!(d.execution_evidence.cancel_attempts, 1);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn terminal_sync_skips_submit_ack_and_cancel_until_confirmed() {
    use super::super::super::execution_state::PredictExecutionState;
    let (mut session, dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    session.use_external_cancel_trigger();
    session.assembly.state.sync_on_terminal = true;
    session.configure_journal().unwrap();
    let before = session.assembly.state.journal_syncs;
    let (intent, context) = intent(&session, "456", 2.6);
    let (id, _) = session.start_submit(&intent, &context).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    let record = &session.assembly.state.records()[&id];
    let mut event = json!({"type":"orderAccepted","orderHash":record.order_hash,
        "orderId":record.details.as_ref().unwrap().order_id,"timestamp":pm_market_data::time::now_ns()/1_000_000});
    assert_eq!(
        deliver(&mut session, event.clone())[0].status,
        OrderEventStatus::Accepted
    );
    session.assembly.state.flush_control(false).unwrap();
    session.start_cancel(&id).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    event["type"] = "orderCancelled".into();
    assert!(deliver(&mut session, event.clone()).is_empty());
    assert_eq!(session.assembly.state.journal_syncs, before);
    event["reason"] = "selfTradePrevention".into();
    assert_eq!(
        deliver(&mut session, event)[0].status,
        OrderEventStatus::Canceled
    );
    assert_eq!(session.assembly.state.journal_syncs, before + 1);
    let identity =
        serde_json::from_slice(&std::fs::read(dir.path().join("predict-execution.json")).unwrap())
            .unwrap();
    drop(session);
    let reopened = PredictExecutionState::open(dir.path(), &identity).unwrap();
    assert_eq!(reopened.records()[&id].status, RecoveryStatus::Canceled);
    let d = reopened.records()[&id].details.as_ref().unwrap();
    assert_eq!(d.execution_evidence.cancel_attempts, 1);
    assert!(d.execution_evidence.accepted_source.is_some());
}

#[tokio::test]
async fn journal_failure_is_a_send_barrier() {
    let (mut session, dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let (intent, context) = intent(&session, "456", 2.6);
    session.start_submit(&intent, &context).unwrap();
    let journal = dir.path().join("execution-recovery.jsonl");
    std::fs::remove_file(&journal).unwrap();
    std::fs::create_dir(&journal).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if session.poll_requests().is_err() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
    assert!(!session.ready(pm_market_data::time::now_ns()));
}

#[test]
fn lock_deadline_requires_server_clock_and_uses_raw_rfc3339() {
    let details = |until: Value, date: Value| {
        std::collections::BTreeMap::from([
            ("removalLockedUntil".into(), until),
            ("httpDate".into(), date),
        ])
    };
    let date = json!("Sat, 07 Nov 2026 12:00:00 GMT");
    assert_eq!(
        super::super::super::rest::removal_delay_ns(&details(
            json!("2026-11-07T12:00:00.150Z"),
            date.clone()
        )),
        Some(150_000_000)
    );
    for until in [Value::Null, json!("nonsense"), json!("1794052800")] {
        assert_eq!(
            super::super::super::rest::removal_delay_ns(&details(until, date.clone())),
            None
        );
    }
    assert_eq!(
        super::super::super::rest::removal_delay_ns(&details(
            json!("2026-11-07T12:00:00.150Z"),
            Value::Null
        )),
        None
    );
}

#[tokio::test]
async fn known_lock_survives_ack_and_manual_cancel_but_not_other_market() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let mut record = session.assembly.state.records()["c-1"].clone();
    let e = &mut record.details.as_mut().unwrap().execution_evidence;
    e.lock_received_ns = Some(pm_market_data::time::now_ns());
    e.lock_delay_ns = Some(300_000_000_000);
    e.venue_details
        .insert("removalLockedUntil".into(), json!("2026-11-07T12:05:00Z"));
    session.assembly.state.append(&record).unwrap();
    session.start_cancel("c-1").unwrap();
    session
        .ledgers
        .get_mut("123")
        .unwrap()
        .arm_ack_cancel("c-1", i64::MAX - 1)
        .unwrap();
    for _ in 0..10 {
        session.start_cancel("c-1").unwrap();
        session.poll().await.unwrap();
    }
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 0);
    assert_eq!(session.ledgers["123"].orders()["c-1"].cancel_attempts, 0);
    let (intent, context) = intent(&session, "456", 2.6);
    session.start_submit(&intent, &context).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
    session.lock_deadlines.clear();
    session.refresh_deadline("c-1");
    assert!(session.lock_deadlines["c-1"].1 > Instant::now());
}

fn deliver(session: &mut Session, event: Value) -> Vec<OrderUpdate> {
    session.account_stream = Some(AccountStream::mock(vec![AccountStreamMessage::Event(
        WalletEvent::parse(event).unwrap(),
    )]));
    session.apply_stream_messages().unwrap()
}

#[tokio::test]
async fn authenticated_failure_reverses_only_its_settlement_and_is_restart_idempotent() {
    use super::super::super::{
        account::Account,
        settlement::{Phase, Source},
    };
    let (mut session, _dir, first, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let mut record = session.assembly.state.records()["c-1"].clone();
    let d = record.details.as_mut().unwrap();
    d.intent.quantity = 2.6;
    d.taker_amount = "2600000000000000000".into();
    d.maker_amount = "2501200000000000000".into();
    session.assembly.state.append(&record).unwrap();
    deliver(&mut session, first.clone());
    let one = session.account.positions["123"];
    let mut second = first.clone();
    second["settlementId"] = "second".into();
    deliver(&mut session, second);
    assert_eq!(session.account.positions["123"], one * U256::from(2));
    let mut failed = first;
    failed["type"] = "orderTransactionFailed".into();
    failed.as_object_mut().unwrap().remove("isMaker");
    let updates = deliver(&mut session, failed.clone());
    assert_eq!(updates.len(), 1);
    assert!(updates[0].fill_correction.is_some());
    assert_eq!(session.account.positions["123"], one);
    let d = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap();
    let failed_entry = d
        .settlements
        .values()
        .find(|e| e.phase == Phase::Failed)
        .unwrap();
    assert_eq!(failed_entry.evidence.source, Source::Wallet);
    assert_eq!(failed_entry.evidence.verified, Some(Phase::Failed));
    assert!(!d.needs_verification(session.assembly.state.session_id));
    assert_eq!(d.order_status, OrderEventStatus::PartiallyFilled);
    assert!(deliver(&mut session, failed).is_empty());
    let mut restored = Account::default();
    restored.restore_baseline(&session.assembly.state).unwrap();
    assert_eq!(restored.positions, session.account.positions);
    assert_eq!(restored.free_collateral, session.account.free_collateral);
    assert_eq!(server.state.gets.load(Ordering::SeqCst), 0);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn failure_first_keeps_tombstone_allows_rematch_and_quarantines_terminal_conflict() {
    use super::super::super::settlement::Phase;
    let (mut session, _dir, first, success) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let mut failed = first.clone();
    failed["type"] = "orderTransactionFailed".into();
    failed.as_object_mut().unwrap().remove("isMaker");
    deliver(&mut session, failed.clone());
    assert_eq!(
        session
            .account
            .positions
            .get("123")
            .copied()
            .unwrap_or_default(),
        U256::ZERO
    );
    assert!(deliver(&mut session, first.clone()).is_empty());
    assert!(deliver(&mut session, failed).is_empty());
    let mut rematch = first;
    rematch["settlementId"] = "rematched".into();
    deliver(&mut session, rematch);
    let quantity = session.account.positions["123"];
    let conflict = deliver(&mut session, success);
    assert!(!conflict[0].reason.is_empty());
    assert_eq!(session.account.positions["123"], quantity);
    let d = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap();
    assert_eq!(
        d.settlements
            .values()
            .filter(|e| e.phase == Phase::Failed)
            .count(),
        1
    );
    assert!(d.needs_verification(session.assembly.state.session_id));
    assert_eq!(server.state.gets.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn success_is_authoritative_once_and_conflicting_failure_never_rolls_it_back() {
    let (mut session, _dir, first, success) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    deliver(&mut session, success.clone());
    let before = (
        session.account.positions.clone(),
        session.account.collateral,
        session.account.free_collateral,
    );
    assert!(deliver(&mut session, success).is_empty());
    let mut failed = first;
    failed["type"] = "orderTransactionFailed".into();
    assert!(!deliver(&mut session, failed)[0].reason.is_empty());
    assert_eq!(
        before,
        (
            session.account.positions.clone(),
            session.account.collateral,
            session.account.free_collateral
        )
    );
    assert_eq!(server.state.gets.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn legacy_ack_and_market_plan_never_invent_acceptance_or_economic_effects() {
    let (mut session, _dir, mut plan, _) = super::super::tests::capture_fixture();
    let _server = server(&mut session).await;
    let mut record = session.assembly.state.records()["c-1"].clone();
    record.details.as_mut().unwrap().execution_evidence = Default::default();
    session.assembly.state.append(&record).unwrap();
    session.sync_orders(&[]).unwrap();
    let replay = session.replay("123").unwrap();
    assert_eq!(replay[0].1.status, OrderEventStatus::Submitted);
    assert!(
        session.ledgers["123"].orders()["c-1"]
            .acknowledged_ns
            .is_none()
    );
    assert!(
        session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .needs_verification(session.assembly.state.session_id)
    );
    plan["type"] = "orderMarketMatchPlan".into();
    assert!(deliver(&mut session, plan).is_empty());
    assert!(session.account.positions.is_empty());
    assert!(session.account.ready);
}

#[tokio::test]
async fn removal_results_preserve_order_and_reopen_command_evidence_in_both_modes() {
    use super::super::super::execution_state::{PredictExecutionState, PredictStateIdentity};
    for account_mode in [false, true] {
        for (response, reason) in [
            ("removed", "removed_pending_terminal"),
            ("noop", "noop_pending_terminal"),
            ("rejected", "locked"),
            ("unknown", "unknown"),
        ] {
            for deadline in [None, Some(Value::Null), Some(json!("2026-11-07T12:00:00Z"))] {
                let (mut session, dir, _, _) =
                    super::super::tests::capture_fixture_mode(account_mode);
                let server = server(&mut session).await;
                *server.state.removal.lock().unwrap() = response.into();
                let mut record = session.assembly.state.records()["c-1"].clone();
                if let Some(raw) = &deadline {
                    record
                        .details
                        .as_mut()
                        .unwrap()
                        .execution_evidence
                        .venue_details
                        .insert("removalLockedUntil".into(), raw.clone());
                }
                session.assembly.state.append(&record).unwrap();
                let before = (
                    session.account.free_collateral,
                    session.account.positions.clone(),
                );
                session.start_cancel("c-1").unwrap();
                until(&mut session, |s| s.requests.is_empty()).await;
                let commands = session.drain_commands();
                assert_eq!(commands.len(), 2);
                assert_eq!(commands[1].reason, reason);
                assert_eq!(
                    commands[1].venue_details.get("removalLockedUntil"),
                    deadline.as_ref()
                );
                assert_eq!(
                    session.assembly.state.records()["c-1"].status,
                    RecoveryStatus::Accepted
                );
                assert_eq!(
                    before,
                    (
                        session.account.free_collateral,
                        session.account.positions.clone()
                    )
                );
                assert!(session.ready(pm_market_data::time::now_ns()));
                assert_eq!(server.state.gets.load(Ordering::SeqCst), 0);
                let identity: PredictStateIdentity = serde_json::from_slice(
                    &std::fs::read(dir.path().join("predict-execution.json")).unwrap(),
                )
                .unwrap();
                let saved = session.assembly.state.records()["c-1"].clone();
                drop(session);
                let state = PredictExecutionState::open(dir.path(), &identity).unwrap();
                assert_eq!(state.records()["c-1"], saved);
                assert_eq!(
                    state.records()["c-1"]
                        .details
                        .as_ref()
                        .unwrap()
                        .execution_evidence
                        .cancel_attempts,
                    1
                );
            }
        }
    }
}

#[tokio::test]
async fn ambiguous_cancel_waits_for_authoritative_terminal_and_late_fill_is_retained() {
    let (mut session, _dir, submitted, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    session.start_cancel("c-1").unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    let record = session.assembly.state.records()["c-1"].clone();
    let control = json!({"type":"orderCancelled","orderHash":record.order_hash,
        "orderId":record.details.as_ref().unwrap().order_id,"timestamp":1794050000000i64});
    assert!(deliver(&mut session, control.clone()).is_empty());
    assert_eq!(
        session.assembly.state.records()["c-1"].status,
        RecoveryStatus::Accepted
    );
    let mut cancelled = control;
    cancelled["reason"] = "selfTradePrevention".into();
    assert_eq!(
        deliver(&mut session, cancelled.clone())[0].status,
        OrderEventStatus::Canceled
    );
    assert!(deliver(&mut session, cancelled).is_empty());
    deliver(&mut session, submitted);
    assert!(session.account.positions["123"] > U256::ZERO);
    assert_eq!(server.state.gets.load(Ordering::SeqCst), 0);
    assert!(session.ledgers["123"].due_cancels(i64::MAX).is_empty());
}

#[tokio::test]
async fn deferred_cancel_persists_intent_without_dispatch() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    session.cancel_backoff.insert(
        "c-1".into(),
        CancelGate::RetryAt(Instant::now() + Duration::from_secs(60)),
    );
    session.start_cancel("c-1").unwrap();
    let saved = session.assembly.state.records()["c-1"]
        .details
        .as_ref()
        .unwrap();
    assert!(saved.pending_cancel);
    assert_eq!(saved.execution_evidence.cancel_attempts, 0);
    assert!(session.requests.is_empty());
}

#[tokio::test]
async fn cancel_observation_capacity_never_counts_an_unsent_request() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    let command = session
        .account
        .begin_cancel(&mut session.assembly.state, "c-1", 1)
        .unwrap()
        .unwrap();
    for _ in 0..COMMAND_CAPACITY {
        session.command_updates.push_back(command.clone());
    }
    session.start_cancel("c-1").unwrap();
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 0);
    assert_eq!(
        session.assembly.state.records()["c-1"]
            .details
            .as_ref()
            .unwrap()
            .execution_evidence
            .cancel_attempts,
        1
    );
    assert!(session.requests.is_empty());
}

#[tokio::test]
async fn legacy_state_reopens_without_inventing_ack_or_reusing_another_account() {
    use super::super::super::execution_state::{PredictExecutionState, PredictStateIdentity};
    for account_mode in [false, true] {
        let (mut session, dir, submitted, _) =
            super::super::tests::capture_fixture_mode(account_mode);
        deliver(&mut session, submitted);
        let mut record = session.assembly.state.records()["c-1"].clone();
        let d = record.details.as_mut().unwrap();
        d.execution_evidence = Default::default();
        d.pending_cancel = true;
        for entry in d.settlements.values_mut() {
            entry.evidence.source = super::super::super::settlement::Source::Stream;
            entry.evidence.verified = None;
            entry.evidence.reported_terminal = None;
        }
        session.assembly.state.append(&record).unwrap();
        let identity: PredictStateIdentity = serde_json::from_slice(
            &std::fs::read(dir.path().join("predict-execution.json")).unwrap(),
        )
        .unwrap();
        drop(session);
        let state = PredictExecutionState::open(dir.path(), &identity).unwrap();
        let d = state.records()["c-1"].details.as_ref().unwrap();
        assert!(d.execution_evidence.accepted_source.is_none());
        assert!(d.pending_cancel);
        assert_eq!(d.execution_evidence.cancel_attempts, 0);
        assert!(d.needs_verification(state.session_id));
        assert_eq!(state.records()["c-1"], record);
        drop(state);
        let mut other = identity;
        other.maker_address = "0x0000000000000000000000000000000000000001".into();
        assert!(PredictExecutionState::open(dir.path(), &other).is_err());
    }
}

#[tokio::test]
async fn invalid_wallet_or_missing_settlement_identity_cannot_authorize_a_failure() {
    for field in ["settlementId", "orderHash", "walletAddress"] {
        let (mut session, _dir, first, _) = super::super::tests::capture_fixture();
        deliver(&mut session, first.clone());
        let before = session.account.positions.clone();
        let mut failed = first;
        failed["type"] = "orderTransactionFailed".into();
        if field == "walletAddress" {
            failed[field] = "0x0000000000000000000000000000000000000001".into();
        } else {
            failed.as_object_mut().unwrap().remove(field);
            if field == "orderHash" {
                failed.as_object_mut().unwrap().remove("orderId");
            }
        }
        if let Ok(event) = WalletEvent::parse(failed) {
            let _ = session.apply_execution_event(&event);
        }
        assert_eq!(session.account.positions, before);
    }
}

#[tokio::test]
async fn reauthentication_network_wait_does_not_block_wallet_economic_events() {
    let (mut session, _dir, first, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.get_blocked.store(true, Ordering::SeqCst);
    session.start_reauthentication();
    until(&mut session, |_| {
        server.state.gets.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(session.reauth_attempted);
    deliver(&mut session, first);
    assert!(session.account.positions["123"] > U256::ZERO);
    assert_eq!(server.get_gate.available_permits(), 0);
    server.get_gate.add_permits(1);
    until(&mut session, |s| s.requests.is_empty()).await;
    assert!(session.rest.auth_token().is_some());
    assert!(!session.reauth_attempted);
}

#[tokio::test]
async fn shutdown_resolves_unknown_post_by_hash_and_waits_for_terminal() {
    for found in [true, false] {
        let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
        let server = server(&mut session).await;
        server.state.submit_unknown.store(true, Ordering::SeqCst);
        *server.state.removal.lock().unwrap() = "removed".into();
        session.cancel_policy.cancel_retry_interval_ms = 5;
        let mut other = session.assembly.state.records()["c-1"].clone();
        other.status = RecoveryStatus::Canceled;
        other.details.as_mut().unwrap().order_status = OrderEventStatus::Canceled;
        session.assembly.state.append(&other).unwrap();
        let (_, id) = start_maker(&mut session);
        until(&mut session, |s| s.requests.is_empty()).await;
        let record = &session.assembly.state.records()[&id];
        let d = record.details.as_ref().unwrap();
        assert!(d.order_id.is_none());
        if found {
            let wallet = session.wallet.trading_account();
            *server.state.lookup.lock().unwrap() = Some(json!({
                "id":"recovered", "marketId":456,"amount":d.taker_amount,"amountFilled":"0","status":"OPEN",
                "order":{"hash":record.order_hash, "maker":wallet,"signer":wallet,"side":0,
                         "makerAmount":d.maker_amount,"takerAmount":d.taker_amount,"tokenId":d.token_id}
            }));
        }
        let before = server.state.gets.load(Ordering::SeqCst);
        let result = session.cancel_all().await;
        assert!(server.state.gets.load(Ordering::SeqCst) > before);
        assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
        let record = &session.assembly.state.records()[&id];
        let d = record.details.as_ref().unwrap();
        if found {
            result.unwrap();
            assert_eq!(d.order_id.as_deref(), Some("recovered"));
            assert_eq!(record.status, RecoveryStatus::Canceled);
            assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
        } else {
            assert!(result.is_err());
            assert!(d.pending_cancel && !terminal(record.status));
            assert_eq!(server.state.cancels.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn shutdown_waits_for_slow_batch_post_and_removes_it_without_ws() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    let mut existing = s.assembly.state.records()["c-1"].clone();
    existing.details.as_mut().unwrap().intent.post_only = true;
    s.assembly.state.append(&existing).unwrap();
    s.enable_ladder();
    five_quotes(&mut s).await;
    s.dispatch_ladder(|_| Some((i64::MAX, 10))).unwrap();
    until(&mut s, |_| server.state.batches.load(Ordering::SeqCst) == 1).await;
    let delayed = async {
        tokio::time::sleep(Duration::from_millis(2200)).await;
        server.submit_gate.add_permits(1);
    };
    let (result, ()) = tokio::join!(s.cancel_all(), delayed);
    result.unwrap();
    assert_eq!(server.state.batches.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 2);
    assert_eq!(s.assembly.state.active_records().count(), 0);
}

#[tokio::test]
async fn shutdown_schedules_late_receipt_without_resubmitting_or_faking_terminal() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    session.cancel_policy.cancel_retry_interval_ms = 60_000;
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    let (intent, context) = intent(&session, "456", 2.6);
    let (id, _) = session.start_submit(&intent, &context).unwrap();
    until(&mut session, |_| {
        server.state.submits.load(Ordering::SeqCst) == 1
    })
    .await;
    server.submit_gate.add_permits(1);
    assert!(
        session
            .cancel_all()
            .await
            .unwrap_err()
            .to_string()
            .contains("journal retained")
    );
    let d = session.assembly.state.records()[&id]
        .details
        .as_ref()
        .unwrap();
    assert!(d.pending_cancel);
    assert!(d.order_id.is_some());
    assert_eq!(d.execution_evidence.cancel_attempts, 1);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
    assert!(server.state.cancels.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn slow_submit_preserves_independent_market_admission_before_http_release() {
    let (mut session, _dir, mut first, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    let (a, ca) = intent(&session, "456", 2.6);
    let (id, _) = session.start_submit(&a, &ca).unwrap();
    let dispatched = until(&mut session, |_| {
        server.state.submits.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(dispatched.iter().any(|u| u.client_order_id == id
        && u.status == OrderEventStatus::Submitted
        && u.reason == "local_dispatched"));
    server.state.submit_blocked.store(false, Ordering::SeqCst);
    let (b, cb) = intent(&session, "789", 2.6);
    let (other, _) = session.start_submit(&b, &cb).unwrap();
    until(&mut session, |s| {
        s.assembly
            .state
            .records()
            .get(&other)
            .and_then(|r| r.details.as_ref())
            .is_some_and(|d| d.order_id.is_some())
    })
    .await;
    first["type"] = "orderTransactionSubmitted".into();
    deliver(&mut session, first);
    assert!(session.account.positions["123"] > U256::ZERO);
    assert!(
        session.assembly.state.records()[&id]
            .details
            .as_ref()
            .unwrap()
            .order_id
            .is_none()
    );
    assert_eq!(server.submit_gate.available_permits(), 0);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 2);
    server.submit_gate.add_permits(1);
    until(&mut session, |s| s.requests.is_empty()).await;
}

#[tokio::test]
async fn configured_market_slippage_is_checked_against_free_collateral_before_post() {
    for account_mode in [false, true] {
        let (mut session, _dir, _, _) = super::super::tests::capture_fixture_mode(account_mode);
        let server = server(&mut session).await;
        session.config.slippage_bps = 100;
        // 原单占用 1.2506，只剩 1.04；无滑点可买 2.6 股，1% 滑点则资金不足。
        session.account.collateral =
            super::super::super::account::integer("2290600000000000000").unwrap();
        session
            .account
            .recompute_available(&session.assembly.state)
            .unwrap();
        let (mut order, context) = intent(&session, "456", 2.6);
        order.order_kind = OrderKind::Market;
        order.time_in_force = pm_contracts::TimeInForce::Ioc;
        order.limit_price = None;
        let (id, _) = session.start_submit(&order, &context).unwrap();
        let mut updates = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !session.requests.is_empty() && Instant::now() < deadline {
            updates.extend(session.poll_requests().unwrap());
            tokio::task::yield_now().await;
        }
        assert!(session.requests.is_empty());
        let denial = updates.iter().find(|u| u.client_order_id == id).unwrap();
        assert_eq!(denial.status, OrderEventStatus::Denied);
        assert_eq!(denial.reason, "insufficient_free_collateral");
        assert!(session.assembly.state.records()[&id].order_hash.is_none());
        assert_eq!(server.state.books.load(Ordering::SeqCst), 1);
        assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn order_options_reach_http_and_keep_venue_rejection_and_ack_boundaries() {
    use pm_contracts::TimeInForce;
    for account_mode in [false, true] {
        for (kind, tif, post_only) in [
            (OrderKind::Limit, TimeInForce::Gtc, true),
            (OrderKind::Limit, TimeInForce::Gtd, true),
            (OrderKind::Market, TimeInForce::Ioc, false),
            (OrderKind::Market, TimeInForce::Fok, false),
        ] {
            let (mut session, _dir, _, _) = super::super::tests::capture_fixture_mode(account_mode);
            let server = server(&mut session).await;
            session.config.slippage_bps = 100;
            server
                .state
                .matching_disabled
                .store(post_only, Ordering::SeqCst);
            let (mut order, context) = intent(&session, "456", 2.6);
            order.order_kind = kind;
            order.time_in_force = tif;
            order.post_only = post_only;
            if kind == OrderKind::Market {
                order.limit_price = None;
            }
            if tif == TimeInForce::Gtd {
                order.valid_until_ns = Some(context.expiry_ns);
            }
            let (id, immediate) = session.start_submit(&order, &context).unwrap();
            assert!(immediate.is_none());
            until(&mut session, |s| s.requests.is_empty()).await;
            assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
            let payload = server.state.payloads.lock().unwrap()[0].clone();
            let data = &payload["data"];
            if post_only {
                assert_eq!(data["strategy"], "LIMIT");
                assert_eq!(data["isPostOnly"], true);
                assert!(data.get("isFillOrKill").is_none());
                assert_eq!(server.state.books.load(Ordering::SeqCst), 0);
            } else {
                assert_eq!(data["strategy"], "MARKET");
                assert_eq!(data["isFillOrKill"], tif == TimeInForce::Fok);
                assert!(data.get("isPostOnly").is_none());
                assert_eq!(data["slippageBps"], "100");
                assert_eq!(data["isMinAmountOut"], false);
                assert_eq!(data["order"]["takerAmount"], "2600000000000000000");
                assert_eq!(data["order"]["makerAmount"], "1050400000000000000");
                assert_eq!(server.state.books.load(Ordering::SeqCst), 1);
            }
            let record = session.assembly.state.records()[&id].clone();
            let details = record.details.as_ref().unwrap();
            assert_eq!(details.intent, order);
            let wire = &data["order"];
            assert_eq!(wire["makerAmount"], details.maker_amount);
            assert_eq!(wire["takerAmount"], details.taker_amount);
            assert_eq!(wire["tokenId"], details.token_id);
            assert_eq!(
                wire["feeRateBps"],
                details.fee_rate_bps.unwrap().to_string()
            );
            assert!(details.execution_evidence.accepted_source.is_none());
            assert!(
                session.ledgers["456"].orders()[&id]
                    .acknowledged_ns
                    .is_none()
            );
            let reason = if post_only {
                "rejectedPostOnly"
            } else {
                "noMarketMatch"
            };
            let rejection = json!({"type":"orderNotAccepted","orderHash":record.order_hash,
                "orderId":details.order_id,"timestamp":pm_market_data::time::now_ns()/1_000_000,"reason":reason});
            let updates = deliver(&mut session, rejection.clone());
            assert_eq!(updates[0].status, OrderEventStatus::Rejected);
            assert_eq!(updates[0].reason, reason);
            assert!(deliver(&mut session, rejection).is_empty());
            assert!(
                session.ledgers["456"].orders()[&id]
                    .acknowledged_ns
                    .is_none()
            );
            assert_eq!(
                session.ledgers["456"]
                    .snapshot(pm_market_data::time::now_ns())
                    .pending_yes_qty,
                0.
            );
            assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
            assert_eq!(server.state.cancels.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn tail_maker_bid_move_withdraws_only_an_undispatched_ticket() {
    use pm_contracts::Strategy;

    for prepared in [true, false] {
        let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
        let server = server(&mut s).await;
        s.enable_ladder();
        s.manual_cancels = true;
        s.account.collateral = integer("50000000000000000000").unwrap();
        s.account.recompute_available(&s.assembly.state).unwrap();
        let (_, market) = intent(&s, "456", 10.);
        let mut c = common::context(0.995, 0.995);
        c.market.market_id = market.market_id.clone();
        c.market.yes_instrument_id = market.yes_instrument_id.clone();
        c.pricing.market_id = market.market_id.clone();
        c.execution.market_id = market.market_id.clone();
        c.market.spot = 100_050.;
        c.market.yes_bid = 0.99;
        c.market.yes_ask = 0.;
        let mut strategy = pm_strategies::create_strategy(pm_strategies::TAIL_V2, None).unwrap();
        let maker = strategy.decide(&c).unwrap().remove(0);
        assert!(maker.post_only);
        let (id, denial) = s.start_submit(&maker, &market).unwrap();
        assert!(denial.is_none());
        strategy.register_order(&id, &maker).unwrap();
        assert!(until(&mut s, |s| s.requests.is_empty()).await.is_empty());
        if !prepared {
            s.dispatch_ladder(|_| Some((i64::MAX, usize::MAX))).unwrap();
        }
        c.market.yes_bid = 0.98;
        assert!(strategy.decide(&c).unwrap().is_empty());
        let pm_strategies::SelectedStrategy::TailV2(tail) = &strategy else {
            unreachable!()
        };
        s.recheck_tail_quotes(tail, &c);
        s.sync_quotes(&mut strategy, false).unwrap();
        s.dispatch_ladder(|_| Some((i64::MAX, usize::MAX))).unwrap();
        let updates = s.poll().await.unwrap();
        let expected = if prepared {
            "quote_retired_before_dispatch"
        } else {
            "local_dispatched"
        };
        assert!(
            updates
                .iter()
                .any(|u| u.client_order_id == id && u.reason == expected)
        );
        until(&mut s, |s| s.requests.is_empty()).await;
        assert_eq!(
            server.state.submits.load(Ordering::SeqCst),
            usize::from(!prepared)
        );
        assert_eq!(strategy.retiring_orders().count(), 0);
    }
}

#[tokio::test]
async fn tail_v2_dispatches_a_separate_maker_and_ioc_batch_and_expires_both() {
    use pm_contracts::Strategy;

    for (expire, deadline, held_post_only) in [
        (false, i64::MAX, None),
        (false, i64::MAX, Some(true)),
        (false, i64::MAX, Some(false)),
        (true, i64::MAX, None),
        (false, 0, None),
    ] {
        let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
        let server = server(&mut s).await;
        s.enable_ladder();
        s.manual_cancels = true;
        s.config.slippage_bps = 100;
        s.account.collateral = integer("50000000000000000000").unwrap();
        s.account.recompute_available(&s.assembly.state).unwrap();
        let (_, market) = intent(&s, "456", 10.);
        let metadata = serde_json::from_value(json!({
            "market_id":"456","slug":"btc","category_id":"1","start_ns":market.start_ns,
            "expiry_ns":market.expiry_ns,"yes_id":"yes-456","no_id":"no-456",
            "price_feed_id":1,"symbol":"btc","decimal_precision":2,"trading_enabled":true
        }))
        .unwrap();
        s.start_prepare_market(&metadata).unwrap();
        until(&mut s, |s| s.requests.is_empty()).await;
        let mut c = common::context(0.995, 0.995);
        c.market.market_id = market.market_id.clone();
        c.market.yes_instrument_id = market.yes_instrument_id.clone();
        c.pricing.market_id = market.market_id.clone();
        c.execution.market_id = market.market_id.clone();
        c.market.spot = 100_050.;
        c.market.yes_bid = 0.96;
        c.market.yes_ask = 0.97;
        c.market.min_order_quantity = Some(0.01);
        let mut strategy = pm_strategies::create_strategy(pm_strategies::TAIL_V2, None).unwrap();
        let orders = strategy.decide(&c).unwrap();
        assert_eq!(orders.len(), 4);
        assert!(orders[3].post_only);
        for order in &orders {
            let (id, denial) = s.start_submit(order, &market).unwrap();
            assert!(denial.is_none());
            strategy.register_order(&id, order).unwrap();
        }
        assert_eq!(s.inflight_counts("456"), [4, 0]);
        let reserved = orders
            .iter()
            .map(|o| o.limit_price.unwrap() * o.quantity)
            .sum::<f64>();
        let before = s.snapshot(&market, pm_market_data::time::now_ns()).unwrap();
        common::approx(before.free_collateral, s.account.free_collateral - reserved);
        if expire {
            s.expire_preparing("456");
        }
        let replies = until(&mut s, |s| s.requests.is_empty()).await;
        assert_eq!(server.state.books.load(Ordering::SeqCst), 0);
        if expire {
            assert_eq!(replies.len(), 4);
            assert!(
                replies
                    .iter()
                    .all(|u| u.reason == "quote_retired_before_dispatch")
            );
            assert_eq!(s.inflight_counts("456"), [0, 0]);
        } else {
            assert!(replies.is_empty());
            assert_eq!(s.ladder.as_ref().unwrap().ready.len(), 4);
        }
        if let Some(post_only) = held_post_only {
            // 模拟其中一笔仍在签名。另一通道可发出，IOC 子单仍须成批派发。
            let queue = &mut s.ladder.as_mut().unwrap().ready;
            let id = queue
                .iter()
                .find(|(_, q)| q.intent.post_only == post_only)
                .unwrap()
                .0
                .clone();
            let held = queue.remove(&id).unwrap();
            s.dispatch_ladder(|_| Some((deadline, usize::MAX))).unwrap();
            until(&mut s, |s| s.requests.is_empty()).await;
            assert_eq!(
                server.state.submits.load(Ordering::SeqCst),
                usize::from(!post_only)
            );
            assert_eq!(
                server.state.batches.load(Ordering::SeqCst),
                usize::from(post_only)
            );
            s.ladder.as_mut().unwrap().ready.insert(id, held);
        }
        // 签名完成后，新单的派发期限也可能已经过去。
        s.dispatch_ladder(|_| Some((deadline, usize::MAX))).unwrap();
        until(&mut s, |s| s.requests.is_empty()).await;
        let sent = !expire && deadline > 0;
        assert_eq!(
            server.state.submits.load(Ordering::SeqCst),
            usize::from(sent)
        );
        assert_eq!(
            server.state.batches.load(Ordering::SeqCst),
            usize::from(sent)
        );
        if !sent {
            assert_eq!(s.inflight_counts("456"), [0, 0]);
        } else {
            let payloads = server.state.payloads.lock().unwrap();
            let data: Vec<_> = payloads
                .iter()
                .filter(|p| p["strategy"] == "MARKET")
                .collect();
            assert_eq!(data.len(), 3);
            assert!(payloads.iter().any(|p| p["data"]["isPostOnly"] == true));
            for (i, order) in data.iter().enumerate() {
                assert_eq!(
                    order["pricePerShare"],
                    format!("{}0000000000000000", 99 - i)
                );
            }
            assert_eq!(data[1]["order"]["makerAmount"], "2175600000000000000");
            assert_eq!(data[1]["order"]["takerAmount"], "2220000000000000000");
            let snapshot = s.snapshot(&market, pm_market_data::time::now_ns()).unwrap();
            common::approx(snapshot.pending_yes_qty, 14.44 + orders[3].quantity);
            common::approx(snapshot.free_collateral, before.free_collateral);
            assert!(strategy.decide(&c).unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn market_ioc_partial_cancel_and_fok_fill_keep_quantity_and_recovery() {
    use super::super::super::{account, execution_state::PredictExecutionState, rest::Lookup};
    use pm_contracts::TimeInForce;
    for account_mode in [false, true] {
        for (tif, cap) in [
            (TimeInForce::Ioc, None),
            (TimeInForce::Ioc, Some(0.41)),
            (TimeInForce::Fok, None),
        ] {
            let (mut session, dir, mut fill, _) =
                super::super::tests::capture_fixture_mode(account_mode);
            let server = server(&mut session).await;
            let (mut order, context) = intent(&session, "456", 2.6);
            order.order_kind = OrderKind::Market;
            order.time_in_force = tif;
            order.limit_price = cap;
            let (id, _) = session.start_submit(&order, &context).unwrap();
            until(&mut session, |s| s.requests.is_empty()).await;
            assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
            let record = session.assembly.state.records()[&id].clone();
            let d = record.details.as_ref().unwrap();
            let accepted = json!({"type":"orderAccepted","orderHash":record.order_hash,
                "orderId":d.order_id,"timestamp":pm_market_data::time::now_ns()/1_000_000});
            assert_eq!(
                deliver(&mut session, accepted.clone())[0].status,
                OrderEventStatus::Accepted
            );
            assert!(deliver(&mut session, accepted).is_empty());
            let (gross, value) = if tif == TimeInForce::Ioc {
                ("1300000000000000000", "520000000000000000")
            } else {
                ("2600000000000000000", "1040000000000000000")
            };
            fill["orderId"] = d.order_id.clone().unwrap().into();
            fill["orderHash"] = record.order_hash.clone().unwrap().into();
            fill["settlementId"] = "market-execution".into();
            fill["timestamp"] = (pm_market_data::time::now_ns() / 1_000_000).into();
            fill["fill"] = json!({"executedSizeWei":gross,"executedPriceWei":"400000000000000000","executedValueWei":value});
            let updates = deliver(&mut session, fill.clone());
            assert_eq!(
                updates[0].status,
                if tif == TimeInForce::Ioc {
                    OrderEventStatus::PartiallyFilled
                } else {
                    OrderEventStatus::Filled
                }
            );
            let position = session.account.positions["4561"];
            assert!(position > U256::ZERO);
            assert!(deliver(&mut session, fill.clone()).is_empty());
            if tif == TimeInForce::Ioc {
                assert!(session.last_refresh.elapsed() >= Duration::from_secs(60));
                assert!(session.account.confirmed_fills.is_empty());
                let canceled = json!({"type":"orderCancelled","orderHash":record.order_hash,"orderId":d.order_id,
                    "timestamp":pm_market_data::time::now_ns()/1_000_000});
                assert!(deliver(&mut session, canceled).is_empty());
                assert!(
                    session.ledgers["456"]
                        .snapshot(pm_market_data::time::now_ns())
                        .pending_yes_qty
                        > 0.
                );
                // 无原因取消沿用歧义补查；用真实本地 GET 交给同一生产终态归一入口。
                let remote = json!({"id":d.order_id,"marketId":456,"amount":d.taker_amount,"amountFilled":"0","status":"FILLED",
                    "order":{"hash":record.order_hash,"maker":session.wallet.trading_account().to_string(),
                        "signer":session.wallet.trading_account().to_string(),"tokenId":d.token_id,"side":0,
                        "makerAmount":d.maker_amount,"takerAmount":d.taker_amount}});
                let app = Router::new().route(
                    "/v1/orders/{hash}",
                    get(move || {
                        let remote = remote.clone();
                        async move { Json(json!({"success":true,"data":remote})) }
                    }),
                );
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let rest = PredictRest::mock(format!("http://{}", listener.local_addr().unwrap()));
                let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                let Lookup::Found(remote) = rest
                    .order(record.order_hash.as_ref().unwrap())
                    .await
                    .unwrap()
                else {
                    panic!("terminal missing")
                };
                task.abort();
                let current = session.assembly.state.records()[&id].clone();
                let (next, update) = account::apply_remote(
                    &current,
                    &remote,
                    session.wallet.trading_account(),
                    pm_market_data::time::now_ns(),
                )
                .unwrap()
                .unwrap();
                assert_eq!(update.status, OrderEventStatus::Canceled);
                session.assembly.state.append(&next).unwrap();
                session
                    .account
                    .recompute_available(&session.assembly.state)
                    .unwrap();
                session.sync_orders(&[]).unwrap();
                assert_eq!(
                    session.ledgers["456"]
                        .snapshot(pm_market_data::time::now_ns())
                        .pending_yes_qty,
                    0.
                );
                assert!(
                    account::apply_remote(
                        &next,
                        &remote,
                        session.wallet.trading_account(),
                        pm_market_data::time::now_ns()
                    )
                    .unwrap()
                    .is_none()
                );
            }
            assert_eq!(session.account.positions["4561"], position);
            assert!(deliver(&mut session, fill).is_empty());
            let expected = session.assembly.state.records()[&id].clone();
            let identity = serde_json::from_slice(
                &std::fs::read(dir.path().join("predict-execution.json")).unwrap(),
            )
            .unwrap();
            drop(session);
            let state = PredictExecutionState::open(dir.path(), &identity).unwrap();
            assert_eq!(state.records()[&id], expected);
            assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
            assert_eq!(server.state.cancels.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn canonical_denials_and_unknown_submission_keep_send_and_recovery_boundaries() {
    use super::super::super::execution_state::{PredictExecutionState, PredictStateIdentity};
    for account_mode in [false, true] {
        let (mut session, dir, _, _) = super::super::tests::capture_fixture_mode(account_mode);
        let server = server(&mut session).await;
        for (kind, tif, post_only) in [
            (OrderKind::Limit, pm_contracts::TimeInForce::Ioc, false),
            (OrderKind::Limit, pm_contracts::TimeInForce::Fok, false),
            (OrderKind::Limit, pm_contracts::TimeInForce::Ioc, true),
            (OrderKind::Limit, pm_contracts::TimeInForce::Fok, true),
            (OrderKind::Market, pm_contracts::TimeInForce::Gtc, false),
            (OrderKind::Market, pm_contracts::TimeInForce::Gtd, false),
            (OrderKind::Market, pm_contracts::TimeInForce::Ioc, true),
            (OrderKind::Market, pm_contracts::TimeInForce::Fok, true),
        ] {
            let (mut order, context) = intent(&session, "456", 2.6);
            order.order_kind = kind;
            order.limit_price = (kind == OrderKind::Limit).then_some(0.4);
            order.time_in_force = tif;
            order.post_only = post_only;
            let (id, update) = session.start_submit(&order, &context).unwrap();
            assert_eq!(update.unwrap().reason, "unsupported_combination");
            assert!(session.assembly.state.records()[&id].order_hash.is_none());
            assert!(session.requests.is_empty());
        }
        assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
        server.state.submit_unknown.store(true, Ordering::SeqCst);
        let (order, context) = intent(&session, "456", 2.6);
        let (id, _) = session.start_submit(&order, &context).unwrap();
        until(&mut session, |s| s.requests.is_empty()).await;
        let record = session.assembly.state.records()[&id].clone();
        assert_eq!(record.status, RecoveryStatus::Unknown);
        assert!(record.order_hash.is_some());
        assert!(
            record
                .details
                .as_ref()
                .unwrap()
                .execution_evidence
                .accepted_source
                .is_none()
        );
        assert!(
            session.ledgers["456"]
                .snapshot(pm_market_data::time::now_ns())
                .pending_yes_qty
                > 0.
        );
        for _ in 0..100 {
            session.poll_requests().unwrap();
        }
        assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
        let identity: PredictStateIdentity = serde_json::from_slice(
            &std::fs::read(dir.path().join("predict-execution.json")).unwrap(),
        )
        .unwrap();
        drop(session);
        let state = PredictExecutionState::open(dir.path(), &identity).unwrap();
        assert_eq!(state.records()[&id], record);
    }
}

#[tokio::test]
async fn wallet_wakeup_preserves_order_and_does_not_spin_on_close() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    session.account_stream = Some(AccountStream::mock(vec![
        AccountStreamMessage::Connected,
        AccountStreamMessage::Disconnected,
    ]));
    tokio::time::timeout(Duration::from_secs(1), session.wait_for_activity())
        .await
        .unwrap();
    let messages = session.account_stream.as_mut().unwrap().drain();
    assert!(matches!(
        messages.as_slice(),
        [
            AccountStreamMessage::Connected,
            AccountStreamMessage::Disconnected
        ]
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(5), session.wait_for_activity())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn worker_failure_is_fatal_without_losing_reserved_order_identity() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let saved = session.assembly.state.records()["c-1"].clone();
    session.requests.spawn(async {
        panic!("controlled worker failure");
        #[allow(unreachable_code)]
        Response::AuthMessage(Ok(String::new()))
    });
    tokio::time::timeout(Duration::from_secs(1), session.wait_for_activity())
        .await
        .unwrap();
    let error = session.poll_requests().unwrap_err();
    assert!(error.to_string().contains("journal retained"));
    assert_eq!(session.assembly.state.records()["c-1"], saved);
}

#[tokio::test]
async fn dependent_sale_keeps_failed_terminal_evidence_across_real_journal_reopen() {
    use super::super::super::{
        account::Account,
        execution_state::{PredictExecutionState, PredictStateIdentity},
        settlement::Phase,
    };
    let (mut session, dir, first, success) = super::super::tests::capture_fixture();
    let mut sale = session.assembly.state.records()["c-1"].clone();
    deliver(&mut session, first.clone());
    sale.client_order_id = "c-sale".into();
    sale.order_hash = Some(format!("0x{}", "ef".repeat(32)));
    let d = sale.details.as_mut().unwrap();
    d.intent.side = OrderSide::Sell;
    d.intent.quantity = 1.;
    d.order_id = Some("sale".into());
    d.maker_amount = "1000000000000000000".into();
    d.taker_amount = "800000000000000000".into();
    session.assembly.state.append(&sale).unwrap();
    let mut sold = first.clone();
    sold["orderId"] = "sale".into();
    sold["orderHash"] = sale.order_hash.clone().unwrap().into();
    sold["settlementId"] = "sale-settlement".into();
    sold["isMaker"] = true.into();
    sold["details"]["quoteType"] = "ASK".into();
    sold["fill"] = json!({"executedSizeWei":"1000000000000000000","executedPriceWei":"800000000000000000","executedValueWei":"800000000000000000"});
    deliver(&mut session, sold);
    let before = (
        session.account.positions.clone(),
        session.account.collateral,
    );
    let mut failed = first;
    failed["type"] = "orderTransactionFailed".into();
    assert!(!deliver(&mut session, failed)[0].reason.is_empty());
    assert_eq!(
        before,
        (
            session.account.positions.clone(),
            session.account.collateral
        )
    );
    let record = session.assembly.state.records()["c-1"].clone();
    let evidence = &record
        .details
        .as_ref()
        .unwrap()
        .settlements
        .values()
        .next()
        .unwrap()
        .evidence;
    assert_eq!(evidence.reported_terminal, Some(Phase::Failed));
    assert!(evidence.quarantine.is_some());
    let identity: PredictStateIdentity =
        serde_json::from_slice(&std::fs::read(dir.path().join("predict-execution.json")).unwrap())
            .unwrap();
    drop(session);
    let state = PredictExecutionState::open(dir.path(), &identity).unwrap();
    assert_eq!(state.records()["c-1"], record);
    let mut account = Account::default();
    account.restore_baseline(&state).unwrap();
    assert_eq!(before, (account.positions, account.collateral));
    let mut event = WalletEvent::parse(success)
        .unwrap()
        .execution()
        .unwrap()
        .unwrap();
    event.source = super::super::super::settlement::Source::Wallet;
    assert!(
        super::super::super::settlement::reduce(&record, &event, pm_market_data::time::now_ns())
            .is_err()
    );
}

async fn five_quotes(s: &mut Session) -> (pm_strategies::SelectedStrategy, MarketContext) {
    s.manual_cancels = true;
    s.account.collateral = integer("50000000000000000000").unwrap();
    s.account.recompute_available(&s.assembly.state).unwrap();
    let (mut order, market) = intent(s, "456", 5.);
    order.post_only = true;
    if s.rest.pools.is_some() {
        order.reason = pm_strategies::SYMMETRIC_MAKER_V2.into();
    }
    let mut maker =
        pm_strategies::create_strategy(pm_strategies::SYMMETRIC_MAKER_V2, None).unwrap();
    for price in 36..=40 {
        order.limit_price = Some(f64::from(price) / 100.);
        let (id, denied) = s.start_submit(&order, &market).unwrap();
        assert!(denied.is_none());
        maker.register_order(&id, &order).unwrap();
    }
    for update in until(s, |s| s.requests.is_empty()).await {
        maker.apply_order_update(&update).unwrap();
        s.observe_quote_id(&mut maker, &update);
    }
    (maker, market)
}

#[tokio::test]
async fn cancel_failures_do_not_compound_or_wait_for_read_recovery() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    let (mut maker, market) = five_quotes(&mut s).await;
    server
        .state
        .cancel_unavailable
        .store(true, Ordering::SeqCst);
    s.sync_quotes(&mut maker, true).unwrap();
    until(&mut s, |s| s.requests.is_empty()).await;
    assert!(s.retry.due());
    assert_eq!(s.failed_cancels.len(), 5);
    assert_eq!(
        s.submit_block_reason(true, "456"),
        Some("predict_cancel_unresolved")
    );
    assert_eq!(s.submit_block_reason(true, "789"), None);
    s.defer_read_error(
        super::super::super::recovery::Retryable {
            retry_after: Some(Duration::from_secs(60)),
        }
        .into(),
    )
    .unwrap();
    server
        .state
        .cancel_unavailable
        .store(false, Ordering::SeqCst);
    *server.state.removal.lock().unwrap() = "removed".into();
    tokio::time::sleep(Duration::from_millis(250)).await;
    s.dispatch_due_cancels().unwrap();
    let updates = until(&mut s, |s| s.requests.is_empty()).await;
    assert_eq!(updates.len(), 5);
    assert_eq!(
        s.snapshot(&market, pm_market_data::time::now_ns())
            .unwrap()
            .pending_yes_qty,
        0.
    );
    assert!(!s.retry.due());
    assert_eq!(s.submit_block_reason(true, "456"), None);
}

#[tokio::test]
async fn one_cancel_token_handles_five_quotes_with_per_id_outcomes() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    let (mut maker, market) = five_quotes(&mut s).await;
    *server.state.removal.lock().unwrap() = "mixed".into();
    let mut h = reqwest::header::HeaderMap::new();
    h.insert(
        "ratelimit",
        r#""rps";r=1;t=1, "rpm";r=20;t=48"#.parse().unwrap(),
    );
    s.rest.limits.observe(Route::Submit, &h, false).unwrap();
    s.sync_quotes(&mut maker, true).unwrap();
    assert!(!s.rest.limits.allows(Route::Cancel));
    let done = until(&mut s, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(s.pending_cancel_results, 0);
    assert_eq!(done.len(), 1);
    let commands = s.drain_commands();
    assert_eq!(commands.len(), 10);
    assert_eq!(
        commands[5..]
            .iter()
            .map(|c| c.reason.as_str())
            .collect::<Vec<_>>(),
        [
            "removed",
            "noop_pending_terminal",
            "locked",
            "unknown",
            "unknown"
        ]
    );
    assert_eq!(done[0].client_order_id, commands[0].client_order_id);
    assert_eq!(
        s.snapshot(&market, pm_market_data::time::now_ns())
            .unwrap()
            .pending_yes_qty,
        20.
    );
}

#[tokio::test]
async fn removed_keeps_only_a_slot_until_wallet_terminal_or_one_second() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    // 按实盘配置刷盘，避免逐笔同步写占满一秒的撤单观察期。
    s.configure_journal().unwrap();
    let server = server(&mut s).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    let (mut maker, market) = five_quotes(&mut s).await;
    s.sync_quotes(&mut maker, true).unwrap();
    until(&mut s, |s| s.requests.is_empty()).await;
    assert_eq!(
        s.snapshot(&market, pm_market_data::time::now_ns())
            .unwrap()
            .pending_yes_qty,
        0.
    );
    assert_eq!(s.inflight_counts("456"), [5, 0]);
    assert_eq!(s.inflight_counts("789"), [0, 0]);
    let mut event = maker_control(&server, "orderCancelled");
    event["details"]["quantity"] = "5.000".into();
    for _ in 0..2 {
        assert!(deliver(&mut s, event.clone()).is_empty());
    }
    assert_eq!(s.inflight_counts("456"), [4, 0]);
    assert!(s.take_released_slots().contains("456"));
    let (_, market) = five_quotes(&mut s).await;
    assert_eq!(s.inflight_counts("456"), [9, 0]);
    for (_, _, until) in s.removed_quotes.values_mut() {
        *until -= Duration::from_secs(1);
    }
    assert!(s.take_released_slots().contains("456"));
    assert_eq!(s.inflight_counts("456"), [5, 0]);
    assert_eq!(
        s.snapshot(&market, pm_market_data::time::now_ns())
            .unwrap()
            .pending_yes_qty,
        25.
    );
}

#[tokio::test]
async fn ladder_holds_ready_orders_until_latest_market_and_inventory_checks() {
    use pm_contracts::Strategy;
    for signal_changed in [true, false] {
        let (mut s, _dir, fill, _) = super::super::tests::capture_fixture();
        let server = server(&mut s).await;
        *server.state.removal.lock().unwrap() = "removed".into();
        let (mut q, ctx) = intent(&s, "456", 5.);
        q.post_only = true;
        let (id, denied) = s.start_submit(&q, &ctx).unwrap();
        assert!(denied.is_none());
        until(&mut s, |s| s.requests.is_empty()).await;
        s.start_cancel(&id).unwrap();
        until(&mut s, |s| s.requests.is_empty()).await;
        s.account
            .positions
            .insert("4561".into(), integer("25000000000000000000").unwrap());
        s.enable_ladder();
        let (mut maker, market) = five_quotes(&mut s).await;
        assert!(s.has_prepared_quotes());
        assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
        if signal_changed {
            let mut decision = common::context(0.34, 0.34);
            decision.market.market_id = market.market_id.clone();
            decision.pricing.market_id = market.market_id.clone();
            decision.market.expiry_ns = market.expiry_ns;
            decision.market.yes_bid = 0.40;
            decision.market.yes_ask = 0.41;
            decision.market.no_bid = 0.59;
            decision.market.no_ask = 0.60;
            decision.execution = s.snapshot(&market, pm_market_data::time::now_ns()).unwrap();
            maker.decide(&decision).unwrap();
        } else {
            let mut late = maker_match(&server, fill, false);
            late["details"]["quantity"] = "5.000".into();
            late["fill"] = json!({"executedSizeWei":"5000000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"2000000000000000000"});
            for u in deliver(&mut s, late) {
                maker.apply_order_update(&u).unwrap();
            }
            let snap = s.snapshot(&market, pm_market_data::time::now_ns()).unwrap();
            assert_eq!((snap.yes_position_qty, snap.pending_yes_qty), (30., 25.));
            maker.recheck_limits(&snap);
        }
        s.sync_quotes(&mut maker, false).unwrap();
        s.dispatch_ladder(|_| Some((i64::MAX, 10))).unwrap();
        let denied = s.poll().await.unwrap();
        assert_eq!(
            denied
                .iter()
                .filter(|u| u.reason == "quote_retired_before_dispatch")
                .count(),
            5
        );
        assert_eq!(server.state.submits.load(Ordering::SeqCst), 1);
        assert_eq!(server.state.batches.load(Ordering::SeqCst), 0);
        assert_eq!(
            s.snapshot(&ctx, pm_market_data::time::now_ns())
                .unwrap()
                .pending_yes_qty,
            0.
        );
    }
}

#[tokio::test]
async fn opening_batch_submits_three_post_only_orders_then_removes_two_on_first_fill() {
    use pm_contracts::Strategy;
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs");
    let config =
        crate::config::RuntimeConfig::load_readonly(dir.join("predict-maker-v2-f-batch.json"))
            .unwrap();
    let mut maker = pm_strategies::create_strategy(
        &config.strategy_name,
        Some(config.strategy_config().unwrap()),
    )
    .unwrap();
    let (mut s, _dir, fill, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    s.enable_ladder();
    s.manual_cancels = true;
    s.account.collateral = integer("50000000000000000000").unwrap();
    s.account.recompute_available(&s.assembly.state).unwrap();
    let (_, market) = intent(&s, "456", 5.);
    let metadata = serde_json::from_value(json!({
        "market_id":"456","slug":"btc","category_id":"1","start_ns":market.start_ns,
        "expiry_ns":market.expiry_ns,"yes_id":"yes-456","no_id":"no-456",
        "price_feed_id":1,"symbol":"btc","decimal_precision":2,"trading_enabled":true
    }))
    .unwrap();
    s.start_prepare_market(&metadata).unwrap();
    until(&mut s, |s| s.requests.is_empty()).await;
    let mut ctx = common::context(0.45, 0.45);
    ctx.market.market_id = market.market_id.clone();
    ctx.market.yes_instrument_id = market.yes_instrument_id.clone();
    ctx.market.no_instrument_id = market.no_instrument_id.clone();
    ctx.pricing.market_id = market.market_id.clone();
    ctx.market.yes_bid = 0.40;
    ctx.market.yes_ask = 0.41;
    ctx.market.no_bid = 0.59;
    ctx.market.no_ask = 0.60;
    ctx.market.spot_obi = Some(0.1);
    ctx.execution.market_id = market.market_id.clone();
    ctx.market.timestamp_ns = pm_market_data::time::now_ns();
    ctx.market.expiry_ns = market.expiry_ns;
    let orders = maker.decide(&ctx).unwrap();
    assert_eq!(orders.len(), 3);
    for order in &orders {
        let (id, denied) = s.start_submit(order, &market).unwrap();
        assert!(denied.is_none());
        maker.register_order(&id, order).unwrap();
    }
    for update in until(&mut s, |s| s.requests.is_empty()).await {
        maker.apply_order_update(&update).unwrap();
        s.observe_quote_id(&mut maker, &update);
    }
    let snap = s.snapshot(&market, pm_market_data::time::now_ns()).unwrap();
    assert_eq!(snap.pending_yes_qty, 15.);
    maker.recheck_limits(&snap);
    s.sync_quotes(&mut maker, false).unwrap();
    s.dispatch_ladder(|_| Some((i64::MAX, 3))).unwrap();
    let mut updates = s.poll().await.unwrap();
    updates.extend(until(&mut s, |s| s.requests.is_empty()).await);
    for update in updates {
        maker.apply_order_update(&update).unwrap();
        s.observe_quote_id(&mut maker, &update);
    }
    assert_eq!(server.state.batches.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.identities.lock().unwrap().len(), 3);
    let mut event = maker_match(&server, fill, false);
    event["details"]["quantity"] = "5.000".into();
    event["fill"] = json!({"executedSizeWei":"5000000000000000000","executedPriceWei":"400000000000000000","executedValueWei":"2000000000000000000"});
    for update in deliver(&mut s, event) {
        maker.apply_order_update(&update).unwrap();
    }
    let snap = s.snapshot(&market, pm_market_data::time::now_ns()).unwrap();
    assert_eq!((snap.yes_position_qty, snap.pending_yes_qty), (5., 10.));
    maker.recheck_limits(&snap);
    assert_eq!(maker.cancel_orders().len(), 2);
    *server.state.removal.lock().unwrap() = "removed".into();
    s.sync_quotes(&mut maker, false).unwrap();
    let removed = until(&mut s, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(removed.len(), 2);
    for update in removed {
        assert_eq!(update.reason, "removed");
        maker.apply_order_update(&update).unwrap();
    }
    ctx.execution = s.snapshot(&market, pm_market_data::time::now_ns()).unwrap();
    assert_eq!(ctx.execution.pending_yes_qty, 0.);
    assert!(maker.decide(&ctx).unwrap().is_empty());
}

#[tokio::test]
async fn maker_dispatches_ready_singles_and_batches_removals_while_submits_are_busy() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    s.config.http.submit_connections = 3;
    s.rest.enable_maker_http(&s.config).unwrap();
    s.enable_ladder();
    five_quotes(&mut s).await;
    assert_eq!(server.state.gets.load(Ordering::SeqCst), 1);
    let target = |_: &str| Some((i64::MAX, 5));
    // 只完成第一笔准备，让它的 POST 回执晚于第二、三笔。
    let ready = &mut s.ladder.as_mut().unwrap().ready;
    let mut later = std::mem::take(ready);
    let (first, quote) = later.pop_first().unwrap();
    ready.insert(first.clone(), quote);
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    s.dispatch_ladder(target).unwrap();
    until(&mut s, |_| server.state.submits.load(Ordering::SeqCst) == 1).await;
    server.state.submit_blocked.store(false, Ordering::SeqCst);
    s.ladder.as_mut().unwrap().ready = later;
    s.dispatch_ladder(target).unwrap();
    assert_eq!(s.ladder.as_ref().unwrap().ready.len(), 2);
    let replies = until(&mut s, |s| s.pending_submit_batches == 1).await;
    let ids: Vec<_> = replies
        .into_iter()
        .map(|u| {
            assert_eq!(u.status, OrderEventStatus::Submitted);
            assert_ne!(u.client_order_id, first);
            u.client_order_id
        })
        .collect();
    assert_eq!(ids.len(), 2);
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    s.dispatch_ladder(target).unwrap();
    until(&mut s, |_| server.state.submits.load(Ordering::SeqCst) == 5).await;
    assert_eq!(s.pending_submit_batches, 3);
    assert_eq!(s.inflight_counts("456"), [5, 0]);
    assert_eq!(server.state.batches.load(Ordering::SeqCst), 0);
    s.start_cancels(&ids).unwrap();
    let removed = until(&mut s, |s| s.pending_cancel_results == 0).await;
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(removed.len(), 2);
    assert!(
        removed
            .iter()
            .all(|u| u.reason == "removed" && ids.contains(&u.client_order_id))
    );
    assert_eq!(s.inflight_counts("456"), [3, 0]);
    server.submit_gate.add_permits(3);
    let last = until(&mut s, |s| s.requests.is_empty()).await;
    assert_eq!(last.len(), 3);
    assert!(last.iter().any(|u| u.client_order_id == first));
    assert_eq!(s.pending_submit_batches, 0);
    assert!(s.preparing_quotes.is_empty());
}

#[tokio::test]
async fn maker_waiting_for_connections_rechecks_deadline_and_reserves_capacity() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    s.config.http.submit_connections = 2;
    s.rest.enable_maker_http(&s.config).unwrap();
    s.enable_ladder();
    let (_, market) = five_quotes(&mut s).await;
    server.state.submit_blocked.store(true, Ordering::SeqCst);
    s.dispatch_ladder(|_| Some((i64::MAX, 5))).unwrap();
    until(&mut s, |_| server.state.submits.load(Ordering::SeqCst) == 2).await;
    assert_eq!(s.ladder.as_ref().unwrap().ready.len(), 3);
    assert_eq!(s.inflight_counts("456"), [5, 0]);
    let snap = s.snapshot(&market, pm_market_data::time::now_ns()).unwrap();
    assert_eq!(snap.pending_yes_qty, 25.);
    server.submit_gate.add_permits(2);
    until(&mut s, |s| s.requests.is_empty()).await;
    s.dispatch_ladder(|_| Some((0, 5))).unwrap();
    let updates = s.poll().await.unwrap();
    assert_eq!(
        updates
            .iter()
            .filter(|u| u.reason == "quote_retired_before_dispatch")
            .count(),
        3
    );
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 2);
    assert_eq!(s.inflight_counts("456"), [2, 0]);
    assert!(s.preparing_quotes.is_empty() && !s.has_prepared_quotes());
}

#[tokio::test]
async fn ladder_batches_only_available_tokens_in_original_order_and_tracks_each_result() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    s.enable_ladder();
    let (mut maker, market) = five_quotes(&mut s).await;
    let mut h = reqwest::header::HeaderMap::new();
    h.insert(
        "ratelimit",
        r#""rps";r=9;t=20, "rpm";r=24;t=40"#.parse().unwrap(),
    );
    s.rest.limits.observe(Route::Submit, &h, false).unwrap();
    server.state.batch_partial.store(true, Ordering::SeqCst);
    s.dispatch_ladder(|_| Some((i64::MAX, 10))).unwrap();
    let local = s.poll().await.unwrap();
    assert_eq!(
        local
            .iter()
            .filter(|u| u.reason == "local_dispatched")
            .count(),
        4
    );
    assert_eq!(
        local
            .iter()
            .filter(|u| u.reason == "predict_rate_limit")
            .count(),
        1
    );
    let replies = until(&mut s, |s| s.requests.is_empty()).await;
    for u in local.iter().chain(replies.iter()) {
        maker.apply_order_update(u).unwrap();
        s.observe_quote_id(&mut maker, u);
    }
    assert_eq!(server.state.batches.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
    assert_eq!(
        replies
            .iter()
            .filter(|u| u.status == OrderEventStatus::Rejected)
            .count(),
        1
    );
    assert_eq!(replies[1].reason, INSUFFICIENT_COLLATERAL);
    assert!(!s.rest.limits.allows(Route::Submit));
    assert!(s.rest.limits.allows(Route::Cancel));
    let snap = s.snapshot(&market, pm_market_data::time::now_ns()).unwrap();
    assert_eq!(snap.pending_yes_qty, 15.);
    *server.state.removal.lock().unwrap() = "removed".into();
    s.sync_quotes(&mut maker, true).unwrap();
    assert_eq!(until(&mut s, |s| s.requests.is_empty()).await.len(), 3);
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(s.inflight_counts("456"), [3, 0]);
}

#[tokio::test]
async fn ladder_rechecks_a_lower_slot_limit_in_submission_order() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    s.enable_ladder();
    five_quotes(&mut s).await;
    s.dispatch_ladder(|_| Some((i64::MAX, 2))).unwrap();
    let updates = s.poll().await.unwrap();
    until(&mut s, |s| s.requests.is_empty()).await;
    assert_eq!(
        updates
            .iter()
            .filter(|u| u.reason == "maker_inflight_limit")
            .count(),
        3
    );
    assert_eq!(server.state.batches.load(Ordering::SeqCst), 1);
    assert_eq!(s.inflight_counts("456"), [2, 0]);
    let mut prices: Vec<_> = s
        .assembly
        .state
        .active_records()
        .filter_map(|r| r.details.as_ref())
        .filter(|d| d.intent.market_id == "456")
        .map(|d| d.intent.limit_price.unwrap())
        .collect();
    prices.sort_by(f64::total_cmp);
    assert_eq!(prices, [0.36, 0.37]);
}

#[tokio::test]
async fn two_replacements_exhaust_the_slot_limit_until_a_terminal_or_timeout() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    // 按实盘配置刷盘，避免逐笔同步写占满一秒的撤单观察期。
    s.configure_journal().unwrap();
    let server = server(&mut s).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    s.enable_ladder();
    for wave in 1..=2 {
        let (mut maker, _) = five_quotes(&mut s).await;
        s.dispatch_ladder(|_| Some((i64::MAX, 10))).unwrap();
        let mut updates = s.poll().await.unwrap();
        updates.extend(until(&mut s, |s| s.requests.is_empty()).await);
        for update in updates {
            maker.apply_order_update(&update).unwrap();
            s.observe_quote_id(&mut maker, &update);
        }
        s.sync_quotes(&mut maker, true).unwrap();
        let ended = until(&mut s, |s| s.requests.is_empty()).await;
        assert_eq!(ended.len(), 5);
        assert_eq!(s.inflight_counts("456"), [5 * wave, 0]);
    }
    let (_, market) = five_quotes(&mut s).await;
    s.dispatch_ladder(|_| Some((i64::MAX, 10))).unwrap();
    let denied = s.poll().await.unwrap();
    assert_eq!(
        denied
            .iter()
            .filter(|u| u.reason == "maker_inflight_limit")
            .count(),
        5
    );
    assert_eq!(
        s.snapshot(&market, pm_market_data::time::now_ns())
            .unwrap()
            .pending_yes_qty,
        0.
    );
    assert_eq!(server.state.batches.load(Ordering::SeqCst), 2);
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn shutdown_removes_a_full_batch_even_with_previous_observations_not_drained() {
    let (mut session, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut session).await;
    session.manual_cancels = true;
    session.account.collateral = integer("500000000000000000000").unwrap();
    session
        .assembly
        .state
        .start_journal_sync(Duration::from_millis(50))
        .unwrap();
    let mut record = session.assembly.state.records()["c-1"].clone();
    record.details.as_mut().unwrap().intent.post_only = true;
    for i in 1..=MAX_REMOVALS {
        record.client_order_id = format!("c-{i}");
        if i > 1 {
            record.order_hash = Some(format!("0x{i:064x}"));
            record.details.as_mut().unwrap().order_id = Some(i.to_string());
        }
        session.assembly.state.append(&record).unwrap();
    }
    let ids: Vec<_> = session.assembly.state.records().keys().cloned().collect();
    server
        .state
        .cancel_unavailable
        .store(true, Ordering::SeqCst);
    session.start_cancels(&ids).unwrap();
    until(&mut session, |s| s.requests.is_empty()).await;
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(session.command_updates.len(), COMMAND_CAPACITY);
    server
        .state
        .cancel_unavailable
        .store(false, Ordering::SeqCst);
    *server.state.removal.lock().unwrap() = "removed".into();
    assert_eq!(session.cancel_all().await.unwrap().len(), MAX_REMOVALS);
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 2);
    assert_eq!(session.drain_commands().len(), 2 * COMMAND_CAPACITY);
    assert_eq!(session.assembly.state.active_records().count(), 0);
}

#[tokio::test]
async fn frozen_after_last_reservation_rejects_unsent_ladder() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    s.enable_ladder();
    let _ = five_quotes(&mut s).await;
    // 旧单 1.2506 + 五档 9.5，少 1 wei 时浮点的前置检查仍通过。
    s.account.collateral = integer("10750599999999999999").unwrap();
    s.account.recompute_available(&s.assembly.state).unwrap();
    s.dispatch_ladder(|_| Some((i64::MAX, 10))).unwrap();
    assert!(!s.account.ready);
    let rejected = until(&mut s, |s| s.requests.is_empty()).await;
    assert_eq!(
        rejected
            .iter()
            .filter(|u| u.reason == "account_not_ready")
            .count(),
        5
    );
    assert_eq!(server.state.batches.load(Ordering::SeqCst), 0);
    assert_eq!(server.state.submits.load(Ordering::SeqCst), 0);
    assert_eq!(s.inflight_counts("456"), [0, 0]);
}

#[tokio::test]
async fn stalled_removal_stops_only_its_market_and_late_removed_releases_immediately() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    server.state.cancel_blocked.store(true, Ordering::SeqCst);
    let (mut maker, ctx) = five_quotes(&mut s).await;
    s.enable_ladder();
    s.sync_quotes(&mut maker, true).unwrap();
    until(&mut s, |_| server.state.cancels.load(Ordering::SeqCst) == 1).await;
    assert_eq!(s.submit_block_reason(true, "456"), None);
    let (mut q, _) = intent(&s, "456", 5.);
    q.post_only = true;
    q.limit_price = Some(0.45);
    let (_, denied) = s.start_submit(&q, &ctx).unwrap();
    assert!(denied.is_none());
    until(&mut s, |s| s.has_prepared_quotes()).await;
    for gate in s.cancel_backoff.values_mut() {
        if let CancelGate::InFlight(start, _) = gate {
            *start -= Duration::from_millis(600);
        }
    }
    assert_eq!(s.submit_block_reason(true, "789"), None);
    assert_eq!(
        s.submit_block_reason(true, "456"),
        Some("predict_cancel_unresolved")
    );
    s.dispatch_ladder(|_| Some((i64::MAX, 10))).unwrap();
    assert_eq!(
        s.poll().await.unwrap()[0].reason,
        "predict_cancel_unresolved"
    );
    assert_eq!(s.inflight_counts("456"), [5, 0]);
    server.cancel_gate.add_permits(1);
    assert_eq!(until(&mut s, |s| s.requests.is_empty()).await.len(), 5);
    assert_eq!(s.submit_block_reason(true, "456"), None);
    assert_eq!(
        s.snapshot(&ctx, pm_market_data::time::now_ns())
            .unwrap()
            .pending_yes_qty,
        0.
    );
    assert_eq!(s.inflight_counts("456"), [5, 0]);
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn timed_out_removal_keeps_exposure_and_retries_the_batch() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    server.state.cancel_blocked.store(true, Ordering::SeqCst);
    let (mut maker, ctx) = five_quotes(&mut s).await;
    s.sync_quotes(&mut maker, true).unwrap();
    tokio::time::timeout(Duration::from_secs(3), s.wait_for_activity())
        .await
        .unwrap();
    assert!(s.poll_requests().unwrap().is_empty());
    assert_eq!(s.failed_cancels.len(), 5);
    assert_eq!(
        s.snapshot(&ctx, pm_market_data::time::now_ns())
            .unwrap()
            .pending_yes_qty,
        25.
    );
    assert_eq!(
        s.submit_block_reason(true, "456"),
        Some("predict_cancel_unresolved")
    );
    server.state.cancel_blocked.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(230)).await;
    s.dispatch_due_cancels().unwrap();
    let updates = until(&mut s, |s| s.requests.is_empty()).await;
    assert_eq!(updates.len(), 5);
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 2);
    assert_eq!(s.submit_block_reason(true, "456"), None);
}

#[tokio::test]
async fn wallet_reconnect_without_reconciliation_still_blocks_new_quotes() {
    let (mut s, _dir, _, _) = super::super::tests::capture_fixture();
    let server = server(&mut s).await;
    *server.state.removal.lock().unwrap() = "removed".into();
    let (mut maker, ctx) = five_quotes(&mut s).await;
    s.account.stream_required = true;
    s.account.stream_connected = true;
    s.account_stream = Some(AccountStream::mock(vec![
        AccountStreamMessage::Disconnected,
        AccountStreamMessage::Connected,
    ]));
    assert!(s.poll().await.unwrap().is_empty());
    assert!(!s.ready(pm_market_data::time::now_ns()));
    let (mut q, _) = intent(&s, "456", 5.);
    q.post_only = true;
    assert_eq!(
        s.start_submit(&q, &ctx).unwrap().1.unwrap().reason,
        "account_not_ready"
    );
    s.sync_quotes(&mut maker, true).unwrap();
    assert_eq!(until(&mut s, |s| s.requests.is_empty()).await.len(), 5);
    assert_eq!(server.state.cancels.load(Ordering::SeqCst), 1);
    assert!(!s.ready(pm_market_data::time::now_ns()));
}
