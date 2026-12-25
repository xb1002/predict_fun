use super::super::{
    change_session, handle_message,
    tests::{frame, market},
};
use super::*;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

fn cfg() -> RestPollingConfig {
    RestPollingConfig {
        enabled: true,
        timeout_ms: 2000,
        ..Default::default()
    }
}

fn pool(slots: Vec<Slot>) -> Pool {
    Pool::new(
        tempfile::tempfile().unwrap(),
        "http://127.0.0.1:1".into(),
        slots,
        Duration::from_millis(10),
        Monitor::default(),
    )
}

fn live(pool: &Pool) -> (Arc<Mutex<State>>, LiveDataFeed, PredictMarket) {
    let mut m = market();
    let now = time::now_ns();
    m.start_ns = now - 60_000_000_000;
    m.expiry_ns = now + 240_000_000_000;
    let state = Arc::new(Mutex::new(State {
        markets: vec![m.clone()],
        rest: Some(pool.health.clone()),
        ..Default::default()
    }));
    let feed = LiveDataFeed::new(100, None).unwrap();
    change_session(&state, &feed, "ws", Some(1));
    handle_message(frame(1, now / 1_000_000 - 200), "ws", &state, &feed).unwrap();
    (state, feed, m)
}

#[test]
fn polling_disabled_by_default_and_exclusive_across_owners() {
    const CHILD_LOCK: &str = "PM_TEST_REST_LOCK";
    if let Some(path) = std::env::var_os(CHILD_LOCK) {
        assert_eq!(owner_lock(Path::new(&path)).unwrap_err(), "pool_in_use");
        return;
    }
    let config: PredictConfig = serde_json::from_value(json!({"enabled":true})).unwrap();
    assert!(!config.rest_polling.enabled);
    let mut config: PredictConfig =
        serde_json::from_value(json!({"enabled":true,"restPolling":{"enabled":true}})).unwrap();
    config.validate().unwrap();
    assert_eq!(config.rest_polling.interval_ms, 10);
    config.rest_polling.interval_ms = 0;
    assert!(config.validate().is_err());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared.lock");
    let guard = owner_lock(&path).unwrap();
    assert_eq!(owner_lock(&path).unwrap_err(), "pool_in_use");
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("polling_disabled_by_default_and_exclusive_across_owners")
        .env(CHILD_LOCK, &path)
        .output()
        .unwrap();
    assert!(child.status.success() && String::from_utf8_lossy(&child.stdout).contains("1 passed"));
    drop(guard);
    owner_lock(&path).unwrap();
}

#[tokio::test]
async fn stable_account_ips_and_fair_rotation_skip_busy_or_disabled_keys() {
    let slots = slots(
        &cfg(),
        "k1,k2,k3,k4,k5,k6,k7",
        "main",
        "10.0.0.1, 10.0.0.2,10.0.0.3",
        2,
    )
    .unwrap();
    assert_eq!(
        slots
            .iter()
            .map(|s| s.source.unwrap().octets()[3])
            .collect::<Vec<_>>(),
        [1, 1, 2, 2, 3, 3, 1]
    );
    let mut p = pool(slots);
    let now = Instant::now();
    for expected in 0..7 {
        assert_eq!(p.next_slot(now), Some(expected));
    }
    assert_eq!(p.next_slot(now), None);
    p.slots[0].disabled = true;
    for q in &mut p.quotas {
        q.busy = false;
    }
    p.quotas[2].busy = true;
    for expected in [1, 3, 4, 5, 6, 1] {
        assert_eq!(p.next_slot(now), Some(expected));
        p.quotas[expected].busy = false;
    }
}

#[tokio::test]
async fn pool_does_not_reuse_other_credentials_or_accept_invalid_sources() {
    for keys in ["", "main", "one, one", "one,,two", "secret\\n value"] {
        assert!(slots(&cfg(), keys, "main", "", 2).is_err());
    }
    for ips in ["0.0.0.0", "10.0.0.1,", "invalid", "10.0.0.2,10.0.0.2"] {
        assert!(slots(&cfg(), "one", "main", ips, 2).is_err());
    }
    assert!(slots(&cfg(), "one", "main", "", 0).is_err());
    assert!(
        slots(&cfg(), "one", "main", "", 2).unwrap()[0]
            .source
            .is_none()
    );
}

#[tokio::test(start_paused = true)]
async fn shared_budget_blocks_the_pair_until_reset_without_affecting_other_keys() {
    let mut config = cfg();
    config.shared_quota_groups = vec![vec![1, 2]];
    let mut p = pool(slots(&config, "a,b,c", "main", "", 2).unwrap());
    let now = Instant::now();
    assert_eq!(p.next_slot(now), Some(0));
    let mut h = HeaderMap::new();
    h.insert("ratelimit-reset", "13".parse().unwrap());
    p.quotas[0].busy = false;
    p.quotas[0].observe(&h, true, now);
    assert_eq!(p.next_slot(now), Some(2));
    p.quotas[2].busy = false;
    h.insert("ratelimit-reset", "4".parse().unwrap());
    h.insert("ratelimit-remaining", "0".parse().unwrap());
    p.quotas[2].observe(&h, false, now);
    assert_eq!(p.next_slot(now), None);
    assert_eq!(p.unavailable_until(now), now + Duration::from_secs(4));
    assert_eq!(p.next_slot(now + Duration::from_secs(4)), Some(2));
    assert_eq!(p.next_slot(now + Duration::from_secs(13)), Some(0));
}

fn response(key: usize, market: &PredictMarket, ms: i64, left: u64) -> Reply {
    let mut headers = HeaderMap::new();
    headers.insert("ratelimit-remaining", left.into());
    headers.insert("ratelimit-reset", "21".parse().unwrap());
    let payload = json!({"success":true,"data":{"marketId":1,"updateTimestampMs":ms,
        "bids":[[0.4,3]],"asks":[[0.6,4]]}});
    Reply {
        key,
        market: market.clone(),
        epoch: 0,
        elapsed: Duration::from_millis(2),
        received: (ms + 3) * 1_000_000,
        result: Ok((StatusCode::OK, headers, Ok(payload))),
    }
}

#[tokio::test]
async fn old_responses_update_quota_but_cannot_resurrect_a_disconnected_or_retired_book() {
    let mut p = pool(slots(&cfg(), "k1,k2", "main", "", 2).unwrap());
    let (state, feed, m) = live(&p);
    let ms = time::now_ns() / 1_000_000;
    p.finish(response(1, &m, ms, 9), &state, &feed);
    let count = feed.metrics().accepted;
    p.finish(response(0, &m, ms - 5, 15), &state, &feed);
    handle_message(frame(1, ms), "ws", &state, &feed).unwrap();
    assert_eq!(feed.metrics().accepted, count);
    let snapshot = p.health.lock().unwrap().snapshot();
    assert_eq!(snapshot["rest_first"], 1);
    assert_eq!(snapshot["rest_lead_us"]["count"], 1);
    assert_eq!(snapshot["stale_drop"], 1);
    assert_eq!(
        snapshot["keys"][0]["last_response_ns"],
        (ms - 2) * 1_000_000
    );
    change_session(&state, &feed, "ws", None);
    p.finish(response(0, &m, ms + 10, 14), &state, &feed);
    assert_eq!(feed.metrics().accepted, count);
    assert_eq!(p.quotas[0].remaining, Some(14));
    change_session(&state, &feed, "ws", Some(2));
    handle_message(frame(2, ms + 11), "ws", &state, &feed).unwrap();
    let count = feed.metrics().accepted;
    p.finish(response(1, &m, ms + 12, 8), &state, &feed);
    assert_eq!(feed.metrics().accepted, count);
    assert_eq!(p.quotas[1].remaining, Some(8));
}

#[tokio::test]
async fn invalid_explicit_ip_pauses_whole_pool_and_stop_interrupts_recovery() {
    let p = pool(slots(&cfg(), "k1,k2", "main", "127.0.0.1,192.0.2.17", 1).unwrap());
    let (state, feed, _) = live(&p);
    let monitor = p.health.clone();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(p.run(state.clone(), feed.clone(), rx));
    tokio::time::timeout(Duration::from_secs(2), async {
        while monitor.lock().unwrap().status != "source_unavailable" {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(monitor.lock().unwrap().keys.iter().all(|k| k.requests == 0));
    let n = feed.metrics().accepted;
    handle_message(frame(1, time::now_ns() / 1_000_000), "ws", &state, &feed).unwrap();
    assert!(feed.metrics().accepted > n);
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_millis(500), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn response_order_and_market_rotation_do_not_leak_a_previous_book() {
    let mut p = pool(slots(&cfg(), "k1,k2", "main", "", 2).unwrap());
    let (state, feed, m) = live(&p);
    let n = feed.metrics().accepted;
    let ms = time::now_ns() / 1_000_000;
    {
        let mut s = state.lock().unwrap();
        s.epoch += 1;
        s.markets.clear();
        s.sync_partitions();
    }
    p.finish(response(0, &m, ms, 0), &state, &feed);
    assert_eq!(p.quotas[0].remaining, Some(0));
    assert_eq!(feed.metrics().accepted, n);
    let mut rejected = response(1, &m, ms + 1, 93);
    rejected.result.as_mut().unwrap().0 = StatusCode::UNAUTHORIZED;
    p.finish(rejected, &state, &feed);
    assert!(p.slots[1].disabled);
    assert_eq!(p.next_slot(Instant::now()), None);
}

#[tokio::test]
async fn http_reuses_per_key_connections_and_recovers_without_waiting_for_a_slow_request() {
    use tokio::sync::{mpsc, oneshot};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut p = pool(slots(&cfg(), "alpha,bravo", "main", "127.0.0.1", 2).unwrap());
    p.base = format!("http://{}/v1", listener.local_addr().unwrap());
    let (state, feed, _) = live(&p);
    let monitor = p.health.clone();
    let (tx, mut requests) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        while let Ok((socket, addr)) = listener.accept().await {
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut conn = BufReader::new(socket);
                loop {
                    let mut line = String::new();
                    if conn.read_line(&mut line).await.unwrap() == 0 {
                        return;
                    }
                    let book = line.starts_with("GET /v1/markets/1/orderbook ");
                    assert!(book || line.starts_with("GET /v1/markets/1 "));
                    let mut key = String::new();
                    loop {
                        line.clear();
                        if conn.read_line(&mut line).await.unwrap() == 0 {
                            return;
                        }
                        if line == "\r\n" {
                            break;
                        }
                        if let Some(k) = line.strip_prefix("x-api-key: ") {
                            key = k.trim().to_owned();
                        }
                        assert!(!line.starts_with("authorization:"));
                    }
                    let (send, rx) = oneshot::channel::<(u16, u64)>();
                    if tx.send((key, addr, book, send)).is_err() {
                        return;
                    }
                    let Ok((status, remaining)) = rx.await else {
                        return;
                    };
                    let payload=json!({"success":true,"data":{"marketId":1,
                        "updateTimestampMs":time::now_ns()/1_000_000, "bids":[[0.4,1]], "asks":[[0.5,2]]}}).to_string();
                    let reply = format!(
                        "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nRateLimit-Remaining: {remaining}\r\nRateLimit-Reset: 1\r\n\r\n{payload}",
                        payload.len()
                    );
                    if conn.get_mut().write_all(reply.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(p.run(state, feed, rx));
    tokio::time::timeout(Duration::from_secs(6), async {
        let mut ports = std::collections::HashMap::new();
        for _ in 0..2 {
            let (k, addr, book, reply) = requests.recv().await.unwrap();
            assert!(!book);
            ports.insert(k, addr);
            reply.send((200, 8)).unwrap();
        }
        assert_ne!(ports["alpha"], ports["bravo"]);
        let (k, addr, book, first) = requests.recv().await.unwrap();
        assert!(book && k == "alpha" && addr == ports["alpha"]);
        let (k, addr, book, second) = requests.recv().await.unwrap();
        assert!(book && k == "bravo" && addr == ports["bravo"]);
        second.send((200, 0)).unwrap();
        first.send((429, 0)).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(300), requests.recv())
                .await
                .is_err()
        );
        assert_eq!(monitor.lock().unwrap().rate_limited, 1);
        let (k, addr, book, reply) = requests.recv().await.unwrap();
        assert!(book && addr == ports[&k]);
        reply.send((200, 4)).unwrap();
    })
    .await
    .unwrap();
    stop.send_replace(true);
    task.await.unwrap().unwrap();
    server.abort();
}
