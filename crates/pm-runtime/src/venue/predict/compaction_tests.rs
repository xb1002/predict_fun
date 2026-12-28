use super::*;
use crate::venue::predict::{
    account_stream::WalletEvent,
    execution_state::{OrderDetails, RecoveryStatus},
    settlement,
};

fn fixture(execute: bool) -> (tempfile::TempDir, RuntimeConfig, PredictStateIdentity) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let runtime = root.join("runtime");
    std::fs::create_dir(&runtime).unwrap();
    let data = root.join("data.json");
    std::fs::write(&data,serde_json::to_vec(&json!({"dataDir":root.join("capture"),"capture":{"enabled":false},"binance":{"enabled":true,"symbols":["btcusdt"],"wsUrls":["wss://stream.binance.com:9443/ws","wss://stream.binance.com:443/ws"],"restUrl":"https://api.binance.com"},"predictPublic":{"enabled":true,"wsUrl":"wss://ws.predict.fun/ws","pageUrl":"https://predict.fun"}})).unwrap()).unwrap();
    let config:RuntimeConfig=serde_json::from_value(json!({"venue":"predict","symbol":"btc","traderId":"TEST-001","dataConfig":data,"rvArtifact":"unused","pricingArtifact":"unused","modelKind":"har_fhs","stateDir":runtime,"logDir":root.join("logs"),"predictExecution":{"enabled":execute,"dryRun":false,"walletAddress":format!("0x{}1","0".repeat(39)),"stateDir":root.join("execution")}})).unwrap();
    std::fs::write(
        runtime.join("predict-observation.json"),
        br#"{"venue":"predict","traderId":"TEST-001"}"#,
    )
    .unwrap();
    drop(crate::state::lock(&runtime).unwrap());
    let identity = PredictStateIdentity {
        schema_version: 2,
        wallet_mode: Default::default(),
        chain_id: 56,
        wallet_address: format!("0x{}1", "0".repeat(39)),
        maker_address: format!("0x{}1", "0".repeat(39)),
        trader_id: config.trader_id.clone(),
    };
    (temp, config, identity)
}
fn event(success: bool) -> WalletEvent {
    WalletEvent::parse(
        serde_json::from_str(if success {
            include_str!("../../../tests/fixtures/predict-success.json")
        } else {
            include_str!("../../../tests/fixtures/predict-submitted.json")
        })
        .unwrap(),
    )
    .unwrap()
}
fn record() -> PredictRecoveryRecord {
    let success = event(true);
    let hash = success.data["orderHash"].as_str().unwrap();
    let intent=serde_json::from_value(json!({"market_id":"123","instrument_id":"predict-123-yes","outcome":"YES","side":"BUY","order_kind":"LIMIT","time_in_force":"GTC","quantity":1.3,"quantity_unit":"BASE","limit_price":0.962,"post_only":false,"position_effect":"OPEN_OR_INCREASE","valid_until_ns":null,"reason":"fixture"})).unwrap();
    let base = PredictRecoveryRecord {
        schema_version: 1,
        updated_at_ns: 1,
        client_order_id: "test-1".into(),
        order_hash: Some(hash.into()),
        status: RecoveryStatus::Accepted,
        details: Some(OrderDetails {
            execution_evidence: Default::default(),
            submitted_session: 0,
            approval_scope: vec![],
            verification_required: None,
            intent,
            token_id: "100".into(),
            maker_amount: "1250600000000000000".into(),
            taker_amount: "1300000000000000000".into(),
            created_at_ns: 1,
            order_id: None,
            filled_wei: "0".into(),
            net_filled_wei: "0".into(),
            applied_settlement_ids: vec![],
            fee_rate_bps: Some(200),
            settlements: BTreeMap::new(),
            order_status: pm_contracts::OrderEventStatus::Accepted,
            pending_cancel: false,
            rejection_reason: None,
        }),
    };
    settlement::reduce(
        &base,
        &success.execution().unwrap().unwrap(),
        100_000_000_000,
    )
    .unwrap()
    .unwrap()
    .0
}
fn populate(config: &RuntimeConfig, identity: &PredictStateIdentity, provisional: bool) {
    let mut state = PredictExecutionState::open(
        config.predict_execution.state_dir.as_ref().unwrap(),
        identity,
    )
    .unwrap();
    let mut r = record();
    // 固定基线时钟位于事件之后，保证窗口选择可重复。
    r.updated_at_ns = 2_000_000_000_000_000;
    if provisional {
        let d = r.details.as_mut().unwrap();
        d.applied_settlement_ids.clear();
        for e in d.settlements.values_mut() {
            e.phase = Phase::Provisional;
            e.estimated_fee = e.actual_fee;
        }
    }
    for _ in 0..3 {
        state.append(&r).unwrap();
    }
    let mut account = Account::default();
    account.updated_at_ns = 2_010_000_000_000_000;
    account.baseline_verified = true;
    account
        .positions
        .insert("100".into(), integer("2598972972972972973").unwrap());
    account.collateral = integer("3749400000000000000").unwrap();
    account.recompute_available(&state).unwrap();
    state.save_account_baseline(&account).unwrap();
}
fn hash(value: &impl Serialize) -> String {
    let t = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(t.path(), serde_json::to_vec(value).unwrap()).unwrap();
    pm_archive::files::sha256_file(t.path()).unwrap()
}
fn labels(path: &Path) -> PathBuf {
    let condition = format!("0x{}", "11".repeat(32));
    let definition:pm_contracts::auxiliary::MarketDefinition=serde_json::from_value(json!({"schema_version":1,"identity":{"venue":"predict","network":"56","product":"btc-5m","native_market_id":"123"},"slug":"same-display-slug","symbol":"btc","start_ns":10_000_000_000i64,"expiry_ns":20_000_000_000i64,"outcomes":[{"outcome":"YES","instrument_id":"predict-123-yes","token_id":"100","index_set":1},{"outcome":"NO","instrument_id":"predict-123-no","token_id":"200","index_set":2}],"condition_id":condition,"chain_id":56,"conditional_tokens":pm_contracts::auxiliary::predict_conditional_tokens(56,false,false).unwrap(),"feed_id":"1","product_revision":"chainlink_point_tie_half_v1","fee_rate_bps":200})).unwrap();
    let metadata = json!({"id":123,"categorySlug":"same-display-slug","marketVariant":"CRYPTO_UP_DOWN","variantData":{"priceFeedProvider":"CHAINLINK","priceFeedSymbol":"BTCUSDT"},"conditionId":condition,"isNegRisk":false,"isYieldBearing":false,"status":"RESOLVED","outcomes":[{"indexSet":1,"onChainId":"100"},{"indexSet":2,"onChainId":"200"}]});
    let evidence = pm_live_evaluation::settlement::predict::Evidence {
        schema_version: 1,
        identity: definition.identity.clone(),
        metadata_url: "https://api.predict.fun/v1/markets/123".into(),
        metadata_sha256: hash(&metadata),
        metadata,
        chain_id: 56,
        contract: definition.conditional_tokens.clone(),
        condition_id: condition,
        tokens: ["100".into(), "200".into()],
        index_sets: [1, 2],
        block_number: 244,
        block_hash: format!("0x{}", "22".repeat(32)),
        head_number: 256,
        block_timestamp: 100,
        confirmations: 12,
        payout_numerators: ["1".into(), "0".into()],
        payout_denominator: "1".into(),
        retrieved_at_ns: 100_000_000_000,
    };
    let settlement=serde_json::from_value(json!({"finalised":true,"yes_value":1.,"source":format!("predict_payout_v1:{}",hash(&evidence)),"confirmed_at_ns":100_000_000_000i64,"revision":1})).unwrap();
    evidence.validate(&definition, &settlement).unwrap();
    let path = path.join("labels.json");
    std::fs::write(
        &path,
        serde_json::to_vec(
            &json!({"key":{"definition":definition,"settlement":settlement,"evidence":evidence}}),
        )
        .unwrap(),
    )
    .unwrap();
    path
}
fn receipt(config: &RuntimeConfig) {
    let runtime = config.state_dir.as_ref().unwrap();
    let mut files = BTreeMap::new();
    files.insert(
        "runtime/identity".to_string(),
        Some(pm_archive::files::sha256_file(&runtime.join("predict-observation.json")).unwrap()),
    );
    if config.predict_execution.enabled {
        let root = config.predict_execution.state_dir.as_ref().unwrap();
        let active = active_directory(root).unwrap();
        for name in ["predict-execution.json", "predict-current.json"] {
            let p = root.join(name);
            files.insert(
                format!("execution/{name}"),
                p.exists()
                    .then(|| pm_archive::files::sha256_file(&p).unwrap()),
            );
        }
        for name in FILES.into_iter().chain(
            super::super::account::history::FILES
                .into_iter()
                .filter(|name| active.join(name).exists()),
        ) {
            let p = active.join(name);
            files.insert(
                format!("active/{name}"),
                p.exists()
                    .then(|| pm_archive::files::sha256_file(&p).unwrap()),
            );
        }
    }
    let r = super::super::maintenance::StopReceipt {
        schema_version: 1,
        run_id: "r".into(),
        instance: crate::auxiliary::describe(config).unwrap(),
        files,
    };
    std::fs::write(
        runtime.join("predict-normal-stop.json"),
        serde_json::to_vec(&r).unwrap(),
    )
    .unwrap();
}
#[test]
fn online_history_is_in_stop_proof_backup_and_offline_compaction() {
    use super::super::account::history;
    let (temp, config, identity) = fixture(true);
    populate(&config, &identity, false);
    let root = config.predict_execution.state_dir.as_ref().unwrap();
    let path = root.join(FILES[1]);
    let mut v: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    v["positions"] = json!({});
    v["inventory_sequence"] = json!(1);
    v["last_inventory_adjustment"] = json!({
        "sequence":1, "account": identity.maker_address,
        "block":{"number":"0x11","hash":format!("0x{}", "aa".repeat(32))},
        "previous":{}, "target":{}, "previous_collateral":v["collateral"],
        "target_collateral":v["collateral"], "reason":"venue_external",
        "covered_settlements":[[record().order_hash.unwrap().to_ascii_lowercase(),event(true).data["settlementId"]]]
    });
    std::fs::write(&path, serde_json::to_vec(&v).unwrap()).unwrap();
    {
        let mut state = PredictExecutionState::open(root, &identity).unwrap();
        let mut account = Account::default();
        account.restore_baseline(&state).unwrap();
        let next = account.archive_candidates(&state).unwrap();
        state.install_history(next);
        state.save_account_baseline(&account).unwrap();
    }
    let slot = root.join(history::FILES[0]);
    let original = snapshot(root, &identity).unwrap().0;
    assert!(
        preview(&config, 3600, None)
            .unwrap()
            .exact_recovery_equivalent
    );
    receipt(&config);
    let bytes = std::fs::read(&slot).unwrap();
    std::fs::write(&slot, b"damaged").unwrap();
    assert!(super::super::maintenance::stop_receipt(&config, "r").is_err());
    assert!(preview(&config, 3600, None).is_err());
    std::fs::write(&slot, bytes).unwrap();
    let result = publish(&config, 3600, None, "r", &temp.path().join("backups")).unwrap();
    let backup = PathBuf::from(result["backup"].as_str().unwrap());
    assert_eq!(snapshot(&backup, &identity).unwrap().0, original);
    let active = active_directory(root).unwrap();
    assert!(!active.join(history::FILES[0]).exists());
    assert_eq!(snapshot(root, &identity).unwrap().0, original);
}

#[test]
fn compaction_collapses_versions_exactly_and_retains_unsettled_and_pending() {
    let (_t, c, i) = fixture(true);
    populate(&c, &i, false);
    let root = c.predict_execution.state_dir.as_ref().unwrap();
    let before = std::fs::read(root.join(FILES[0])).unwrap();
    let folded = candidate(&c, 3600, None).unwrap();
    assert_eq!(folded.report.before_records, 1);
    assert_eq!(folded.report.after_records, 1);
    assert_eq!(folded.report.journal_rows, 3);
    assert!(folded.report.exact_recovery_equivalent);
    assert!(folded.files[FILES[0]].len() < before.len());
    assert_eq!(std::fs::read(root.join(FILES[0])).unwrap(), before);
    let (_t, c, i) = fixture(true);
    populate(&c, &i, true);
    let proof = labels(_t.path());
    let kept = candidate(&c, 3600, Some(&proof)).unwrap();
    assert_eq!(kept.report.after_records, 1);
    assert_eq!(kept.report.retired_orders, 0);
}
#[test]
fn compaction_publishes_one_generation_and_preserves_redeemable_inventory_twice() {
    let (t, c, i) = fixture(true);
    populate(&c, &i, false);
    let proof = labels(t.path());
    let root = c.predict_execution.state_dir.as_ref().unwrap();
    let original = snapshot(root, &i).unwrap().0;
    receipt(&c);
    let result = publish(&c, 3600, Some(&proof), "r", &t.path().join("backups")).unwrap();
    assert_eq!(result["report"]["after_records"], 0);
    assert_eq!(result["report"]["retired_orders"], 1);
    println!(
        "{}",
        json!({"fixture_compaction":{"input_bytes":result["report"]["input_bytes"],"output_bytes":result["report"]["output_bytes"],"elapsed_ms":result["report"]["elapsed_ms"],"journal_rows":result["report"]["journal_rows"],"before_records":result["report"]["before_records"],"after_records":result["report"]["after_records"],"retired_orders":result["report"]["retired_orders"]}})
    );
    let backup = PathBuf::from(result["backup"].as_str().unwrap());
    assert!(backup.join(FILES[0]).is_file());
    for _ in 0..2 {
        let (restored, state) = snapshot(root, &i).unwrap();
        assert!(state.records().is_empty());
        assert_eq!(state.retired.len(), 1);
        assert_eq!(
            restored["account"]["positions"],
            original["account"]["positions"]
        );
        assert_eq!(
            restored["account"]["collateral"],
            original["account"]["collateral"]
        );
        assert_eq!(restored["query_after_ms"], original["query_after_ms"]);
        assert_eq!(restored["available_bits"], original["available_bits"]);
        assert!(retired_event(&state, &event(false)).unwrap());
        assert!(retired_event(&state, &event(true)).unwrap());
        let mut conflict = event(true);
        conflict.data["fee"]["amountWei"] = json!("1");
        assert!(retired_event(&state, &conflict).is_err());
    }
    receipt(&c);
    let second = publish(&c, 3600, Some(&proof), "r", &t.path().join("backups")).unwrap();
    assert_eq!(second["report"]["after_records"], 0);
    assert!(
        Path::new(second["backup"].as_str().unwrap())
            .join("predict-current.json")
            .is_file()
    );
    let state = PredictExecutionState::open(root, &i).unwrap();
    assert!(state.records().is_empty());
    assert_eq!(state.retired.len(), 1);
}
#[test]
fn stop_receipt_allows_new_strategy_choices_only_for_the_same_instance() {
    use super::super::maintenance::{StopReceipt, stop_receipt};
    use pm_contracts::monitoring::Feature;

    let (_t, mut c, _) = fixture(false);
    receipt(&c);
    let path = c
        .state_dir
        .as_ref()
        .unwrap()
        .join("predict-normal-stop.json");
    let mut old: StopReceipt = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let features = &mut old.instance.monitoring.features;
    let control = features.get_mut(&Feature::RuntimeControl).unwrap();
    control.strategies.retain(|s| s != pm_strategies::TAIL_V2);
    std::fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
    stop_receipt(&c, "r").unwrap();
    assert!(stop_receipt(&c, "other-run").is_err());
    c.trader_id = "OTHER-001".into();
    assert!(stop_receipt(&c, "r").is_err());
    c.trader_id = "TEST-001".into();
    old.instance
        .monitoring
        .features
        .get_mut(&Feature::RuntimeControl)
        .unwrap()
        .strategies
        .push("unknown".into());
    std::fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
    assert!(stop_receipt(&c, "r").is_err());
}

#[test]
fn publication_requires_stop_receipt_unchanged_files_and_exclusive_locks() {
    let (t, c, i) = fixture(true);
    populate(&c, &i, false);
    let backup = t.path().join("backups");
    assert!(publish(&c, 3600, None, "r", &backup).is_err());
    receipt(&c);
    let lock = crate::state::lock(c.state_dir.as_ref().unwrap()).unwrap();
    assert!(publish(&c, 3600, None, "r", &backup).is_err());
    drop(lock);
    let root = c.predict_execution.state_dir.as_ref().unwrap();
    let lock = PredictExecutionState::open(root, &i).unwrap();
    assert!(publish(&c, 3600, None, "r", &backup).is_err());
    drop(lock);
    std::fs::OpenOptions::new()
        .append(true)
        .open(root.join(FILES[0]))
        .unwrap()
        .write_all(b"{partial")
        .unwrap();
    assert!(publish(&c, 3600, None, "r", &backup).is_err());
    assert!(!root.join("predict-current.json").exists());
}
#[test]
fn uncommitted_generation_is_ignored_committed_partial_or_wrong_identity_is_rejected() {
    let (t, c, i) = fixture(true);
    populate(&c, &i, false);
    let root = c.predict_execution.state_dir.as_ref().unwrap();
    let generation = root.join("generations/g-interrupted");
    std::fs::create_dir_all(&generation).unwrap();
    std::fs::write(generation.join(FILES[0]), "partial").unwrap();
    assert_eq!(active_directory(root).unwrap(), *root);
    assert!(snapshot(root, &i).is_ok());
    std::fs::write(root.join("predict-current.json"),serde_json::to_vec(&json!({"schema_version":1,"generation":"g-interrupted","identity_sha256":pm_archive::files::sha256_file(&root.join("predict-execution.json")).unwrap(),"required_files":FILES})).unwrap()).unwrap();
    assert!(snapshot(root, &i).is_err());
    std::fs::remove_file(root.join("predict-current.json")).unwrap();
    receipt(&c);
    publish(&c, 3600, None, "r", &t.path().join("backups")).unwrap();
    let mut wrong = i.clone();
    wrong.wallet_address = format!("0x{}2", "0".repeat(39));
    std::fs::write(
        root.join("predict-execution.json"),
        serde_json::to_vec(&wrong).unwrap(),
    )
    .unwrap();
    assert!(active_directory(root).is_err());
}
#[test]
fn observation_maintenance_never_reads_or_creates_execution_state() {
    let (t, c, _) = fixture(false);
    let execution = c.predict_execution.state_dir.as_ref().unwrap();
    super::super::maintenance::stopped(&c, "r", None).unwrap();
    let result = publish(&c, 3600, None, "r", &t.path().join("backups")).unwrap();
    assert_eq!(result["report"]["recovered"]["account"], "unavailable");
    assert!(!execution.exists());
    super::super::maintenance::begin(&c).unwrap();
    assert!(super::super::maintenance::stop_receipt(&c, "r").is_err());
}

#[test]
fn unresolved_queries_and_external_coverage_are_retained_without_dust_rounding() {
    for field in ["unresolved_orders", "external_signals"] {
        let (t, c, i) = fixture(true);
        populate(&c, &i, false);
        let proof = labels(t.path());
        let root = c.predict_execution.state_dir.as_ref().unwrap();
        let path = root.join("predict-account-baseline.json");
        let mut baseline: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let hash = record().order_hash.unwrap();
        baseline[field][&hash] = if field == "unresolved_orders" {
            json!(1)
        } else {
            json!(["s2", "s1"])
        };
        std::fs::write(&path, serde_json::to_vec(&baseline).unwrap()).unwrap();
        let candidate = candidate(&c, 3600, Some(&proof)).unwrap();
        assert_eq!(candidate.report.after_records, 1);
        assert_eq!(candidate.report.retired_orders, 0);
        assert_eq!(
            candidate.report.recovered["account"]["positions"],
            baseline["positions"]
        );
        assert!(candidate.report.exact_recovery_equivalent);
    }
}

#[test]
fn retired_rest_duplicates_are_idempotent_and_fee_or_reopened_order_conflicts_fail() {
    let (t, c, i) = fixture(true);
    populate(&c, &i, false);
    let proof = labels(t.path());
    receipt(&c);
    publish(&c, 3600, Some(&proof), "r", &t.path().join("backup")).unwrap();
    let root = c.predict_execution.state_dir.as_ref().unwrap();
    let mut state = PredictExecutionState::open(root, &i).unwrap();
    let mut account = Account::default();
    account.restore_baseline(&state).unwrap();
    let positions = account.positions.clone();
    let collateral = account.collateral;
    let e = event(true);
    let row = json!({"settlementId":e.data["settlementId"],"transactionHash":format!("0x{}","ee".repeat(32)),"priceExecuted":e.data["fill"]["executedPriceWei"],"taker":{"hash":e.data["orderHash"],"quoteType":"Bid","amount":e.data["fill"]["executedSizeWei"],"fee":{"amount":e.data["fee"]["amountWei"],"type":"SHARES"}},"makers":[]});
    let snapshot = |matches| crate::venue::predict::recovery::ReadSnapshot {
        open: vec![],
        positions: positions.clone(),
        matches,
        remote: BTreeMap::new(),
        approvals: vec![],
        collateral,
        pending: false,
        proof: None,
        failed: vec![],
        external_gross: BTreeMap::new(),
        external_unverified: false,
    };
    account
        .apply_refresh(
            snapshot(vec![row.clone(), row.clone()]),
            i.wallet_address.parse().unwrap(),
            &mut state,
            2_010_000_000_000_001,
        )
        .unwrap();
    assert_eq!(account.positions, positions);
    assert_eq!(account.collateral, collateral);
    assert!(state.records().is_empty());
    let mut conflict = row.clone();
    conflict["taker"]["fee"]["amount"] = json!("1");
    assert!(
        account
            .apply_refresh(
                snapshot(vec![row, conflict]),
                i.wallet_address.parse().unwrap(),
                &mut state,
                2_010_000_000_000_002
            )
            .is_err()
    );
}

#[test]
fn quarantined_confirmed_order_is_not_retired_by_compaction() {
    let (t, c, i) = fixture(true);
    populate(&c, &i, false);
    let proof = labels(t.path());
    let root = c.predict_execution.state_dir.as_ref().unwrap();
    {
        let mut state = PredictExecutionState::open(root, &i).unwrap();
        let mut r = state.records().values().next().unwrap().clone();
        r.details.as_mut().unwrap().verification_required = Some("venue evidence pending".into());
        state.append(&r).unwrap();
    }
    let kept = candidate(&c, 3600, Some(&proof)).unwrap();
    assert_eq!(kept.report.after_records, 1);
    assert_eq!(kept.report.retired_orders, 0);
    assert!(kept.report.exact_recovery_equivalent);
}
