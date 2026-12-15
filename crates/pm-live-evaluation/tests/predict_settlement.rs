use alloy_primitives::U256;
use pm_live_evaluation::{
    ingest::market_from_record,
    settlement::{
        Resolver,
        predict::{self, Config},
    },
};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    time::{Duration, Instant},
};

fn fixture() -> (pm_evaluation::samples::Market, Value) {
    let mut definition: Value =
        serde_json::from_str(include_str!("fixtures/auxiliary-market.json")).unwrap();
    definition["conditional_tokens"] =
        json!(pm_contracts::auxiliary::predict_conditional_tokens(56, false, false).unwrap());
    let condition = format!("0x{}", "11".repeat(32));
    definition["condition_id"] = json!(condition);
    let metadata = json!({"id":123,"categorySlug":"same-display-slug","marketVariant":"CRYPTO_UP_DOWN","variantData":{"priceFeedProvider":"CHAINLINK","priceFeedSymbol":"BTCUSDT"},"conditionId":condition,"isNegRisk":false,"isYieldBearing":false,"status":"RESOLVED",
        "outcomes":[{"indexSet":1,"onChainId":"100"},{"indexSet":2,"onChainId":"200"}]});
    let run = json!({"venue":"predict","strategy_name":"taker_ioc_v1","strategy":{},"pricing_model_version":"m"});
    let record = json!({"kind":"evaluation_market","definition":definition,"context":{"market_id":"123","yes_instrument_id":"predict-123-yes","no_instrument_id":"predict-123-no","start_ns":10_000_000_000i64,"expiry_ns":20_000_000_000i64,"tick_size":0.001}});
    (market_from_record("r", &run, &record).unwrap(), metadata)
}
fn mock(responses: Vec<(u16, Value)>) -> (String, std::thread::JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = std::thread::spawn(move || {
        let mut requests = vec![];
        for (status, response) in responses {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "缺少预期的只读请求");
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    Err(e) => panic!("{e}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut reader = BufReader::new(&socket);
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header == "\r\n" {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse::<usize>().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            if request.starts_with("POST ") {
                let body: Value = serde_json::from_slice(&body).unwrap();
                assert!(matches!(
                    body["method"].as_str(),
                    Some("eth_chainId" | "eth_blockNumber" | "eth_getBlockByNumber" | "eth_call")
                ));
                requests.push(body);
            } else {
                assert!(request.starts_with("GET /markets/123 "));
                requests.push(json!({"method":"metadata"}));
            }
            let text = response.to_string();
            write!(socket,"HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nRetry-After: 7\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",text.len()).unwrap();
        }
        requests
    });
    (url, handle)
}
#[test]
fn exact_payout_rejects_unsupported_and_overflow_instead_of_rounding() {
    for (n, d, expected) in [
        ([1, 0], 1, Some(1.0)),
        ([0, 1], 1, Some(0.0)),
        ([1, 1], 2, Some(0.5)),
        ([0, 0], 0, None),
    ] {
        assert_eq!(
            predict::payout(n.map(U256::from), U256::from(d)).unwrap(),
            expected
        );
    }
    assert!(predict::payout([1, 2].map(U256::from), U256::from(3)).is_err());
    assert!(predict::payout([U256::MAX, U256::from(1)], U256::MAX).is_err());
}

#[test]
fn official_metadata_requires_chain_contract_condition_tokens_and_index_mapping() {
    let (market, metadata) = fixture();
    let d = market.definition.unwrap();
    predict::verify_metadata(&d, &metadata).unwrap();
    for field in [
        "id",
        "conditionId",
        "isNegRisk",
        "isYieldBearing",
        "outcomes",
    ] {
        let mut broken = metadata.clone();
        broken[field] = Value::Null;
        assert!(predict::verify_metadata(&d, &broken).is_err());
    }
    let mut bad = d.clone();
    bad.chain_id = 97;
    assert!(predict::verify_metadata(&bad, &metadata).is_err());
    let mut bad = d.clone();
    bad.conditional_tokens = "0x0000000000000000000000000000000000000001".into();
    assert!(predict::verify_metadata(&bad, &metadata).is_err());
    let mut bad = d;
    bad.outcomes[0].token_id = Some("999".into());
    assert!(predict::verify_metadata(&bad, &metadata).is_err());
}

#[test]
fn exchange_confirmed_labels_need_only_one_get_and_preserve_evidence() {
    for yes in [1.0, 0.0] {
        let (market, mut metadata) = fixture();
        metadata["outcomes"][0]["status"] = json!(if yes == 1.0 { "WON" } else { "LOST" });
        metadata["outcomes"][1]["status"] = json!(if yes == 1.0 { "LOST" } else { "WON" });
        let (url, server) = mock(vec![(200, json!({"success":true,"data":metadata}))]);
        let resolver = Resolver::new()
            .unwrap()
            .with_predict(Config {
                api_url: url,
                rpc_url: None,
                api_key_env: None,
                confirmations: 0,
            })
            .unwrap();
        let batch = resolver
            .fetch_batch(&[market.clone()], 30_000_000_000)
            .unwrap();
        assert!(batch.errors.is_empty(), "{:?}", batch.errors);
        let key = &market.identity.slug;
        let label = &batch.labels[key];
        assert_eq!(label.yes_value, yes);
        let proof = &batch.exchange_evidence[key];
        proof
            .validate(market.definition.as_ref().unwrap(), label)
            .unwrap();
        let mut conflicting = proof.clone();
        conflicting.metadata["resolution"] = json!({"indexSet":if yes == 1.0 {2} else {1}});
        assert!(
            conflicting
                .validate(market.definition.as_ref().unwrap(), label)
                .is_err()
        );
        assert!(batch.evidence.is_empty());
        assert_eq!(server.join().unwrap(), vec![json!({"method":"metadata"})]);
    }
}

#[test]
fn disputed_missing_conflicting_404_429_never_publish_labels() {
    let (market, metadata) = fixture();
    for mode in ["unknown", "conflict", "disputed", "missing", "limited"] {
        let mut payload = metadata.clone();
        match mode {
            "disputed" => payload["status"] = json!("DISPUTED"),
            "conflict" => {
                payload["outcomes"][0]["status"] = json!("WON");
                payload["outcomes"][1]["status"] = json!("WON");
            }
            _ => {}
        }
        let status = match mode {
            "missing" => 404,
            "limited" => 429,
            _ => 200,
        };
        let (url, server) = mock(vec![(status, json!({"success":true,"data":payload}))]);
        let resolver = Resolver::new()
            .unwrap()
            .with_predict(Config {
                api_url: url,
                rpc_url: None,
                api_key_env: None,
                confirmations: 0,
            })
            .unwrap();
        let batch = resolver
            .fetch_batch(&[market.clone()], 30_000_000_000)
            .unwrap();
        assert!(batch.labels.is_empty());
        assert!(batch.exchange_evidence.is_empty());
        if mode == "limited" {
            assert_eq!(batch.retry_after_by_market[&market.identity.slug], 7);
        }
        if mode == "disputed" {
            assert!(batch.errors.is_empty());
        } else {
            assert_eq!(batch.errors.len(), 1);
        }
        assert_eq!(server.join().unwrap().len(), 1);
    }
}
