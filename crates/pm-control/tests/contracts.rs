use pm_control::*;
use serde_json::json;

fn settings(name: &str) -> Settings {
    Settings {
        schema_version: 1,
        revision: 0,
        trader_id: "t".into(),
        symbol: "btc".into(),
        strategy_name: name.into(),
        strategy: canonical(name, json!({})).unwrap(),
        gtc: Some(GtcSettings {
            cancel_mode: Default::default(),
            cancel_after_ms: 1000,
            cancel_retry_interval_ms: 500,
        }),
        order_submission_enabled: false,
        applied_at_ns: 0,
        request: None,
        restart_source: None,
    }
}

#[test]
fn strategy_catalog_is_execution_neutral_and_uses_canonical_parameters() {
    let entries = strategy_descriptions().unwrap();
    assert_eq!(entries.len(), pm_strategies::available_strategies().len());
    for entry in entries {
        assert!(entry.get("execution").is_none());
        let name = entry["name"].as_str().unwrap();
        let mut defaults = entry["defaults"].clone();
        defaults.as_object_mut().unwrap().remove("name");
        assert_eq!(defaults, canonical(name, json!({})).unwrap());
    }
}

#[test]
fn tail_v2_validates_mode_and_threshold_hot_updates() {
    let initial = settings(pm_strategies::TAIL_V2);
    assert_eq!(initial.strategy["execution_mode"], "mixed");
    for mode in ["maker", "taker", "mixed", "unknown"] {
        let update = serde_json::from_value(json!({"request_id":"mode","expected_revision":0,
            "strategy_patch":{"execution_mode":mode,"base_quantity":100.}}))
        .unwrap();
        let candidate = initial.candidate(&update, 1, false);
        if mode == "unknown" {
            assert!(candidate.is_err());
        } else {
            let next = candidate.unwrap();
            assert_eq!(next.strategy["execution_mode"], mode);
            assert_eq!(next.strategy["base_quantity"], 100.);
            assert_eq!(next.strategy["min_distance_bps"], 5.);
        }
    }
    assert!(
        canonical(
            pm_strategies::TAIL_V2,
            json!({"cancel_probability_threshold":1.})
        )
        .is_err()
    );
}

#[test]
fn maker_v2_updates_the_ladder_without_loading_v1_parameters() {
    let initial = settings(pm_strategies::SYMMETRIC_MAKER_V2);
    assert_eq!(
        initial.strategy,
        json!({"start_edge":0.03, "levels":5, "order_quantity":5.0, "net_cap":50.0, "max_inflight_per_side":10,
            "opening_batch_levels":null, "max_open_exposure":null, "side_cap":null,
            "obi_threshold":null, "full_cap_edge":null, "reduce_edge":null, "reduce_levels":null,
            "flat_tolerance_qty":null, "min_pair_profit":null})
    );
    let change = |patch| {
        let update = serde_json::from_value(json!({
            "request_id":"ladder", "expected_revision":0, "strategy_patch":patch
        }))
        .unwrap();
        initial.candidate(&update, 1, false)
    };
    let next = change(json!({"levels":3,"start_edge":0.0})).unwrap();
    assert_eq!(next.strategy["levels"], 3);
    assert_eq!(next.strategy["start_edge"], 0.);
    assert!(change(json!({"levels":6})).is_err());
    assert!(change(json!({"max_inflight_per_side":0})).is_err());
    assert_eq!(
        change(json!({"max_inflight_per_side":8})).unwrap().strategy["max_inflight_per_side"],
        8
    );
    assert!(change(json!({"net_cap":4.})).is_err());
    assert!(change(json!({"overlap_improve":true})).is_err());
    let configured = change(json!({"obi_threshold":-0.1, "full_cap_edge":0.08,
        "reduce_edge":0., "reduce_levels":3, "flat_tolerance_qty":1.0, "min_pair_profit":0.01}))
    .unwrap();
    assert_eq!(configured.strategy["obi_threshold"], -0.1);
    assert_eq!(configured.strategy["reduce_edge"], 0.);
    assert_eq!(configured.strategy["flat_tolerance_qty"], 1.);
    for patch in [
        json!({"obi_threshold":-1.01}),
        json!({"obi_threshold":1.01}),
        json!({"full_cap_edge":0.03}),
        json!({"full_cap_edge":1.}),
        json!({"reduce_levels":3}),
        json!({"reduce_edge":0.,"reduce_levels":2}),
        json!({"reduce_edge":-0.01}),
        json!({"flat_tolerance_qty":1.0}),
        json!({"reduce_edge":0.02, "flat_tolerance_qty":-0.01}),
        json!({"reduce_edge":0.02, "flat_tolerance_qty":50.}),
        json!({"min_pair_profit":0.01}),
        json!({"reduce_edge":0.,"min_pair_profit":-0.01}),
    ] {
        assert!(change(patch).is_err());
    }
}

#[test]
fn maker_v2_can_switch_opening_batches_without_enabling_execution() {
    let initial = settings(pm_strategies::SYMMETRIC_MAKER_V2);
    let change = |s: &pm_control::Settings, patch| {
        let update = serde_json::from_value(json!({
            "request_id":format!("batch-{}", s.revision), "expected_revision":s.revision,
            "strategy_patch":patch
        }))
        .unwrap();
        s.candidate(&update, 1, false)
    };
    let dual = change(
        &initial,
        json!({
            "levels":1, "opening_batch_levels":2, "max_inflight_per_side":3,
            "net_cap":5., "max_open_exposure":15., "side_cap":15., "obi_threshold":0., "reduce_edge":0.02
        }),
    )
    .unwrap();
    assert_eq!(dual.strategy["opening_batch_levels"], 2);
    let triple = change(&dual, json!({"opening_batch_levels":3})).unwrap();
    assert_eq!(triple.strategy["opening_batch_levels"], 3);
    assert!(!triple.order_submission_enabled);
    for bad in [
        json!({"opening_batch_levels":1}),
        json!({"opening_batch_levels":4}),
        json!({"max_inflight_per_side":2}),
        json!({"max_open_exposure":4.}),
        json!({"full_cap_edge":0.08}),
        json!({"side_cap":null}),
        json!({"reduce_edge":null}),
    ] {
        assert!(change(&triple, bad).is_err());
    }
    let original = change(&triple, json!({"opening_batch_levels":null})).unwrap();
    assert!(original.strategy["opening_batch_levels"].is_null());
    assert!(!original.order_submission_enabled);
}

#[test]
fn applied_record_roundtrip_keeps_effective_control_settings() {
    let mut actual = settings("taker_ioc_v1");
    actual.revision = 7;
    actual.applied_at_ns = 12;
    let row = actual.applied_record("control_applied", "run", 12).unwrap();
    let decoded = pm_contracts::monitoring::AppliedSettings::from_record(&row).unwrap();
    assert_eq!(decoded.timestamp_ns, Some(12));
    assert_eq!(decoded.parameter_revision, Some(7));
    assert_eq!(
        decoded.gtc,
        Some(serde_json::to_value(actual.gtc.unwrap()).unwrap())
    );
    assert!(!decoded.submission_enabled);
}

#[test]
fn default_control_settings_expose_all_new_taker_fields_without_expanding_cache_serialization() {
    let defaults = pm_strategies::TakerIocV1Config::default();
    let compact = serde_json::to_value(&defaults).unwrap();
    let complete = settings("taker_ioc_v1");
    let expected = json!({
        "order_quantity_mode":"fixed", "min_order_quantity":5.0,
        "max_order_quantity":15.0, "inflight_order_mode":"single", "max_inflight_quantity":null
    });
    for (field, value) in expected.as_object().unwrap() {
        assert!(
            compact.get(field).is_none(),
            "{field} 默认值不进入历史缓存指纹"
        );
        assert_eq!(
            complete.strategy.get(field),
            Some(value),
            "{field} 控制接口完整可见"
        );
    }

    let mut legacy = complete.clone();
    for field in expected.as_object().unwrap().keys() {
        legacy.strategy.as_object_mut().unwrap().remove(field);
    }
    let dir = tempfile::tempdir().unwrap();
    save(dir.path(), &legacy).unwrap();
    let path = dir.path().join("00000000000000000000.json");
    let before = std::fs::read(&path).unwrap();
    assert_eq!(latest(dir.path()).unwrap().unwrap(), complete);
    assert_eq!(
        std::fs::read(&path).unwrap(),
        before,
        "读取旧记录不改写文件"
    );
}

#[test]
fn all_new_taker_fields_allow_updates_from_defaults_and_reset_to_defaults() {
    let original = settings("taker_ioc_v1");
    let patch = json!({
        "order_quantity_mode":"dynamic_net_room", "min_order_quantity":6.0,
        "max_order_quantity":12.345, "inflight_order_mode":"multiple", "max_inflight_quantity":20.0
    });
    let update: Update = serde_json::from_value(json!({
        "request_id":"dynamic-fields", "expected_revision":0, "strategy_patch":patch
    }))
    .unwrap();
    let changed = original.candidate(&update, 100, false).unwrap();
    for (field, value) in patch.as_object().unwrap() {
        assert_eq!(changed.strategy.get(field), Some(value));
    }
    let reset_patch: serde_json::Map<String, serde_json::Value> = patch
        .as_object()
        .unwrap()
        .keys()
        .map(|field| (field.clone(), original.strategy[field].clone()))
        .collect();
    let reset: Update = serde_json::from_value(json!({
        "request_id":"reset-dynamic-fields", "expected_revision":1, "strategy_patch":reset_patch
    }))
    .unwrap();
    let restored = changed.candidate(&reset, 200, false).unwrap();
    assert_eq!(restored.strategy, original.strategy);
    assert!(!restored.order_submission_enabled);
    let dir = tempfile::tempdir().unwrap();
    save(dir.path(), &changed).unwrap();
    save(dir.path(), &restored).unwrap();
    assert_eq!(latest(dir.path()).unwrap().unwrap(), restored);
}
#[test]
fn old_taker_settings_restore_quantity_default_and_allow_validated_update() {
    let mut old = settings("taker_ioc_v1");
    old.strategy
        .as_object_mut()
        .unwrap()
        .remove("order_quantity");
    let dir = tempfile::tempdir().unwrap();
    save(dir.path(), &old).unwrap();
    let original_bytes = std::fs::read(dir.path().join("00000000000000000000.json")).unwrap();
    let restored = latest(dir.path()).unwrap().unwrap();
    assert_eq!(restored.strategy["order_quantity"], 5.0);
    let mut update: Update = serde_json::from_value(json!({
        "request_id":"quantity", "expected_revision":0, "strategy_patch":{"order_quantity":7.0}
    }))
    .unwrap();
    assert_eq!(
        restored.candidate(&update, 1, false).unwrap().strategy["order_quantity"],
        7.0
    );
    update.strategy_patch = Some(json!({"order_quantity":0}));
    assert!(restored.candidate(&update, 2, false).is_err());
    assert_eq!(
        std::fs::read(dir.path().join("00000000000000000000.json")).unwrap(),
        original_bytes
    );
}
#[test]
fn update_is_validated_merged_versioned_and_durable() {
    for name in ["taker_ioc_v1", "tail_ioc_v1"] {
        let original = settings(name);
        let mut u = Update {
            request_id: "request-1".into(),
            expected_revision: 0,
            strategy_patch: Some(json!({"start_edge":0.16})),
            gtc_patch: None,
            order_submission_enabled: None,
        };
        let next = original.candidate(&u, 100, false).unwrap();
        assert_eq!(next.strategy["start_edge"], 0.16);
        assert_eq!(
            next.strategy["cooldown_ns"],
            original.strategy["cooldown_ns"]
        );
        assert!(!next.order_submission_enabled);
        let dir = tempfile::tempdir().unwrap();
        save(dir.path(), &next).unwrap();
        assert_eq!(latest(dir.path()).unwrap().unwrap(), next);
        assert!(save(dir.path(), &next).is_err());
        assert!(next.candidate(&u, 200, false).is_err());
        u.strategy_patch = Some(json!({"start_edge":-1}));
        assert!(original.candidate(&u, 100, false).is_err());
        u.strategy_patch = Some(json!({"model": "changed"}));
        assert!(original.candidate(&u, 100, false).is_err());
        u.strategy_patch = None;
        u.order_submission_enabled = Some(true);
        assert!(original.candidate(&u, 100, false).is_err());
        let enabled = original.candidate(&u, 100, true).unwrap();
        u.expected_revision = enabled.revision;
        u.order_submission_enabled = Some(false);
        let disabled = enabled.candidate(&u, 200, true).unwrap();
        u.expected_revision = disabled.revision;
        u.order_submission_enabled = Some(true);
        assert!(
            disabled
                .candidate(&u, 300, true)
                .unwrap()
                .order_submission_enabled
        );
    }
}

#[test]
fn gtc_updates_validate_atomically_and_preserve_the_other_fields() {
    for name in ["taker_ioc_v1", "tail_ioc_v1"] {
        let original = settings(name);
        let update: Update = serde_json::from_value(json!({
            "request_id":"gtc-1", "expected_revision":0,
            "strategy_patch":{"time_in_force":"GTC"},
            "gtc_patch":{"cancel_after_ms":1500,"cancel_retry_interval_ms":250}
        }))
        .unwrap();
        let changed = original.candidate(&update, 100, false).unwrap();
        assert_eq!(changed.strategy["time_in_force"], "GTC");
        assert_eq!(
            changed.gtc,
            Some(GtcSettings {
                cancel_mode: Default::default(),
                cancel_after_ms: 1500,
                cancel_retry_interval_ms: 250
            })
        );
        assert!(!changed.order_submission_enabled);
        let dir = tempfile::tempdir().unwrap();
        save(dir.path(), &changed).unwrap();
        assert_eq!(latest(dir.path()).unwrap().unwrap(), changed);
        for patch in [
            json!({}),
            json!({"cancel_after_ms":0}),
            json!({"cancel_retry_interval_ms":0}),
            json!({"cancel_after_ms":u64::MAX}),
        ] {
            let mut bad = update.clone();
            bad.gtc_patch = Some(serde_json::from_value(patch).unwrap());
            assert!(original.candidate(&bad, 100, false).is_err());
            assert_eq!(original.strategy, settings(name).strategy);
            assert_eq!(original.gtc.as_ref().unwrap().cancel_after_ms, 1000);
        }
        let partial: Update = serde_json::from_value(json!({
            "request_id":"gtc-2", "expected_revision":1,
            "gtc_patch":{"cancel_after_ms":2000}
        }))
        .unwrap();
        let next = changed.candidate(&partial, 200, false).unwrap();
        assert_eq!(next.gtc.as_ref().unwrap().cancel_retry_interval_ms, 250);
        assert_eq!(next.strategy, changed.strategy);
    }
    for patch in [
        json!({"cancel_after_ms":-1}),
        json!({"cancel_after_ms":1.5}),
        json!({"unexpected":100}),
    ] {
        assert!(serde_json::from_value::<GtcPatch>(patch).is_err());
    }
}

#[test]
fn old_control_settings_do_not_invent_gtc_values() {
    let mut legacy = serde_json::to_value(settings("taker_ioc_v1")).unwrap();
    legacy.as_object_mut().unwrap().remove("gtc");
    let legacy: Settings = serde_json::from_value(legacy).unwrap();
    assert!(legacy.gtc.is_none());
    let update: Update = serde_json::from_value(json!({
        "request_id":"legacy", "expected_revision":0, "strategy_patch":{"start_edge":0.16}
    }))
    .unwrap();
    assert!(legacy.candidate(&update, 100, false).unwrap().gtc.is_none());
    assert!(
        serde_json::to_value(update)
            .unwrap()
            .get("gtc_patch")
            .is_none()
    );
}

#[test]
fn cancel_mode_is_compatible_validated_and_persisted() {
    let legacy: GtcSettings =
        serde_json::from_value(json!({"cancel_after_ms":500,"cancel_retry_interval_ms":300}))
            .unwrap();
    assert_eq!(legacy.cancel_mode, pm_contracts::GtcCancelMode::AfterSubmit);
    let original = settings("taker_ioc_v1");
    let update: Update = serde_json::from_value(
        json!({"request_id":"mode","expected_revision":0,"gtc_patch":{"cancel_mode":"on_ack"}}),
    )
    .unwrap();
    let next = original.candidate(&update, 1, false).unwrap();
    assert_eq!(
        next.gtc.as_ref().unwrap().cancel_mode,
        pm_contracts::GtcCancelMode::OnAck
    );
    assert_eq!(next.gtc.as_ref().unwrap().cancel_after_ms, 1000);
    let dir = tempfile::tempdir().unwrap();
    save(dir.path(), &next).unwrap();
    assert_eq!(latest(dir.path()).unwrap().unwrap(), next);
    assert!(serde_json::from_value::<GtcPatch>(json!({"cancel_mode":"invalid"})).is_err());
    let update: Update = serde_json::from_value(
        json!({"request_id":"strict-mode","expected_revision":1,"gtc_patch":{"cancel_mode":"on_ack_only"}}),
    ).unwrap();
    let strict = next.candidate(&update, 2, false).unwrap();
    assert_eq!(
        strict.gtc.as_ref().unwrap().cancel_mode,
        pm_contracts::GtcCancelMode::OnAckOnly
    );
    assert_eq!(strict.gtc.as_ref().unwrap().cancel_after_ms, 1000);
    save(dir.path(), &strict).unwrap();
    assert_eq!(latest(dir.path()).unwrap().unwrap(), strict);
}
