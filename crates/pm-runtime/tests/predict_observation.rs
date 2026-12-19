#[path = "../../pm-strategies/tests/common/mod.rs"]
mod common;
use pm_contracts::{ManagedStrategy, Strategy};
use pm_runtime::{
    config::{RuntimeConfig, Venue},
    venue::predict::observation,
};

#[test]
fn shared_decision_matches_without_pending_balance_or_position_side_effects() {
    let mut expected = pm_strategies::create_strategy("taker_ioc_v1", None).unwrap();
    let mut observed = pm_strategies::create_strategy("taker_ioc_v1", None).unwrap();
    let context = common::context(0.9, 0.9);
    let original = context.execution.clone();
    let before = observed.snapshot_state();
    let intents = expected.decide(&context).unwrap();
    assert!(!intents.is_empty());
    let (actual, _) = observation::decide(&mut observed, &context).unwrap();
    assert_eq!(
        serde_json::to_value(&actual).unwrap(),
        serde_json::to_value(&intents).unwrap()
    );
    assert_eq!(observed.snapshot_state(), before);
    assert_eq!(context.execution, original);
    let (second, _) = observation::decide(&mut observed, &context).unwrap();
    assert_eq!(actual, second);
    let mut no_edge = common::context(0.5, 0.5);
    let (out, reason) = observation::decide(&mut observed, &no_edge).unwrap();
    assert!(out.is_empty());
    assert!(reason.is_some());
    no_edge.execution.pending_yes_qty = 1.;
    assert!(observation::decide(&mut observed, &no_edge).is_err());
    let mut expired = context.clone();
    expired.market.timestamp_ns = expired.market.expiry_ns;
    expired.execution.timestamp_ns = expired.market.expiry_ns;
    let (out, reason) = observation::decide(&mut observed, &expired).unwrap();
    assert!(out.is_empty());
    assert!(reason.is_some());
    let mut empty = context.clone();
    empty.market.no_ask = 0.;
    let (out, reason) = observation::decide(&mut observed, &empty).unwrap();
    assert!(out.is_empty());
    assert_eq!(reason, Some("market_quote_missing"));
}
#[test]
fn live_paused_keeps_fair_context_but_emits_no_new_candidates() {
    let context = common::context(0.9, 0.9);
    let mut strategy = pm_strategies::create_strategy("taker_ioc_v1", None).unwrap();
    let before = strategy.snapshot_state();
    for _ in 0..3 {
        let (candidates, reason) =
            observation::decide_for_mode(&mut strategy, &context, true, false).unwrap();
        assert!(candidates.is_empty());
        assert_eq!(reason, Some("submission_disabled"));
        assert_eq!(strategy.snapshot_state(), before);
    }
    let (observed, _) =
        observation::decide_for_mode(&mut strategy, &context, false, false).unwrap();
    assert!(!observed.is_empty());
    assert_eq!(strategy.snapshot_state(), before);
    let (live, _) = observation::decide_for_mode(&mut strategy, &context, true, true).unwrap();
    assert_eq!(live, observed);
}

#[test]
fn v2_observation_is_stateless_and_pause_retires_the_whole_ladder() {
    let mut strategy =
        pm_strategies::create_strategy(pm_strategies::SYMMETRIC_MAKER_V2, None).unwrap();
    let before = strategy.snapshot_state();
    let context = common::context(0.60, 0.60);
    let (quotes, _) = observation::decide_for_mode(&mut strategy, &context, false, false).unwrap();
    assert_eq!(quotes.len(), 5);
    assert_eq!(strategy.snapshot_state(), before);
    for (i, quote) in quotes.iter().enumerate() {
        let update = common::update(
            pm_contracts::OrderEventStatus::Accepted,
            &i.to_string(),
            100,
        );
        strategy.replay_order(quote, &update).unwrap();
    }
    let saved = serde_json::to_value(strategy.snapshot_state()).unwrap();
    let mut restored =
        pm_strategies::create_strategy(pm_strategies::SYMMETRIC_MAKER_V2, None).unwrap();
    restored
        .restore_state(serde_json::from_value(saved).unwrap())
        .unwrap();
    assert!(restored.decide(&context).unwrap().is_empty());
    let (paused, _) = observation::decide_for_mode(&mut restored, &context, true, false).unwrap();
    assert!(paused.is_empty());
    assert_eq!(restored.cancel_orders().len(), 5);
    assert!(restored.decide(&context).unwrap().is_empty());
}

#[test]
fn pausing_live_maker_retires_both_sides_without_releasing_orders() {
    let mut strategy = pm_strategies::create_strategy(
        pm_strategies::SYMMETRIC_MAKER_V1,
        Some(pm_strategies::StrategyConfig::Maker(
            pm_strategies::SymmetricMakerV1Config {
                start_edge: 0.04,
                ..Default::default()
            },
        )),
    )
    .unwrap();
    let context = common::context(0.5, 0.5);
    let (orders, _) = observation::decide_for_mode(&mut strategy, &context, true, true).unwrap();
    assert_eq!(orders.len(), 2);
    for (id, order) in ["yes", "no"].into_iter().zip(orders) {
        strategy.register_order(id, &order).unwrap();
        let mut ack = common::update(pm_contracts::OrderEventStatus::Accepted, id, 100);
        ack.instrument_id = order.instrument_id;
        strategy.on_order_update(&ack).unwrap();
    }
    let (paused, _) = observation::decide_for_mode(&mut strategy, &context, true, false).unwrap();
    assert!(paused.is_empty());
    assert_eq!(strategy.cancel_orders(), ["yes", "no"]);
    assert!(strategy.decide(&context).unwrap().is_empty());
}

fn config() -> RuntimeConfig {
    serde_json::from_value(serde_json::json!({"venue":"predict","dataConfig":"unused","rvArtifact":"unused","pricingArtifact":"unused","modelKind":"har_fhs"})).unwrap()
}
#[test]
fn execution_switches_probes_and_foreign_state_are_rejected() {
    let mut c = config();
    assert_eq!(c.venue, Venue::Predict);
    c.validate_venue(false).unwrap();
    c.execution_client_enabled = true;
    assert!(c.validate_venue(false).is_err());
    c.execution_client_enabled = false;
    c.order_submission_enabled = true;
    assert!(c.validate_venue(false).is_err());
    c.order_submission_enabled = false;
    assert!(c.validate_venue(true).is_err());
    let d = tempfile::tempdir().unwrap();
    std::fs::write(d.path().join("checkpoint.json"), "{}").unwrap();
    c.state_dir = Some(d.path().into());
    assert!(c.validate_venue(false).is_err());
}

#[test]
fn warmup_and_run_initialize_once_and_reject_foreign_identity_or_checkpoint() {
    let t = tempfile::tempdir().unwrap();
    let mut c = config();
    c.state_dir = Some(t.path().join("state"));
    c.validate_venue(false).unwrap();
    assert!(!c.state_dir.as_ref().unwrap().exists());
    drop(observation::initialize_state(&c).unwrap());
    std::fs::write(c.state_dir.as_ref().unwrap().join("warmup.csv"), "fixture").unwrap();
    for _ in 0..2 {
        c.validate_venue(false).unwrap();
        drop(observation::initialize_state(&c).unwrap());
    }
    let mut other = c.clone();
    other.trader_id = "FOREIGN-001".into();
    assert!(other.validate_venue(false).is_err());
    std::fs::write(c.state_dir.as_ref().unwrap().join("checkpoint.json"), "{}").unwrap();
    assert!(observation::initialize_state(&c).is_err());
}
