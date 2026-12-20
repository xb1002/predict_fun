mod common;

use pm_contracts::{
    DecisionContext, ManagedStrategy, OrderEventStatus as Status, Outcome, Strategy, TradeIntent,
    Validate,
};
use pm_strategies::{
    SYMMETRIC_MAKER_V2, SymmetricMakerV2Config as Config, SymmetricMakerV2Strategy as Maker,
};

fn book(fair: f64, bid: f64, ask: f64) -> DecisionContext {
    let mut ctx = common::context(fair, fair);
    ctx.market.yes_bid = bid;
    ctx.market.yes_ask = ask;
    ctx.market.no_bid = 1. - ask;
    ctx.market.no_ask = 1. - bid;
    ctx
}

fn prices(intents: &[TradeIntent], outcome: Outcome) -> Vec<u32> {
    intents
        .iter()
        .filter(|x| x.outcome == outcome)
        .map(|x| (100. * x.limit_price.unwrap()).round() as u32)
        .collect()
}

fn maker(levels: usize) -> Maker {
    Maker::new(Config {
        levels,
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn fixed_edge_is_clipped_by_both_depth_and_post_only() {
    let mut strategy = maker(5);
    for (fair, expected) in [
        (0.60, &[51, 50, 49, 48, 47][..]),
        (0.54, &[51, 50, 49, 48, 47]),
        (0.53, &[50, 49, 48, 47, 46]),
        (0.52, &[49, 48, 47, 46]),
        (0.51, &[48, 47, 46]),
        (0.50, &[47, 46]),
        (0.49, &[46]),
        (0.48, &[]),
    ] {
        let mut ctx = book(fair, 0.50, 0.52);
        ctx.pricing.raw_up_probability = 0.25;
        let orders = strategy.decide(&ctx).unwrap();
        assert_eq!(prices(&orders, Outcome::Yes), expected);
        assert!(orders.iter().all(|x| x.post_only
            && x.quantity == 5.
            && x.reason == SYMMETRIC_MAKER_V2
            && x.edge.unwrap() >= 0.03 - 1e-10));
    }
    let narrow = book(0.90, 0.50, 0.51);
    assert_eq!(
        prices(&maker(1).decide(&narrow).unwrap(), Outcome::Yes),
        [50]
    );
    let deep = book(0.52, 0.50, 0.52);
    assert!(prices(&maker(1).decide(&deep).unwrap(), Outcome::Yes).is_empty());
    assert_eq!(
        prices(&maker(3).decide(&deep).unwrap(), Outcome::Yes),
        [49, 48]
    );
    let mirrored = book(0.46, 0.48, 0.50);
    assert_eq!(
        prices(&maker(3).decide(&mirrored).unwrap(), Outcome::No),
        [51, 50, 49]
    );
}

#[test]
fn full_lots_only_and_budget_is_shared_across_both_sides() {
    let mut strategy = maker(5);
    let mut ctx = book(0.30, 0.21, 0.22);
    assert_eq!(
        prices(&strategy.decide(&ctx).unwrap(), Outcome::Yes),
        [21, 20]
    );
    ctx.execution.yes_position_qty = 40.1;
    assert_eq!(prices(&strategy.decide(&ctx).unwrap(), Outcome::Yes), [21]);
    ctx.execution.yes_position_qty = 45.1;
    assert!(strategy.decide(&ctx).unwrap().is_empty());
    let mut both = book(0.50, 0.49, 0.51);
    both.execution.free_collateral = 4.65;
    let orders = strategy.decide(&both).unwrap();
    assert_eq!(orders.len(), 2);
    assert_eq!(prices(&orders, Outcome::Yes), [47, 46]);
    both.execution.free_collateral = 100.;
    both.execution.yes_position_qty = 50.;
    let orders = strategy.decide(&both).unwrap();
    assert!(prices(&orders, Outcome::Yes).is_empty());
    assert_eq!(prices(&orders, Outcome::No), [47, 46, 45]);
}

#[test]
fn differences_are_by_price_and_canceling_orders_still_reserve_capacity() {
    let mut strategy = maker(5);
    let mut ctx = book(0.53, 0.50, 0.52);
    ctx.execution.yes_position_qty = 25.;
    let orders = strategy.decide(&ctx).unwrap();
    for order in &orders {
        let id = order.limit_price.unwrap().to_string();
        strategy.register_order(&id, order).unwrap();
        assert!(strategy.observe_order_id("market", &id, false));
    }
    ctx.execution.pending_yes_qty = 25.;
    ctx.pricing = common::context(0.55, 0.55).pricing;
    assert!(strategy.decide(&ctx).unwrap().is_empty());
    assert_eq!(strategy.cancel_orders(), ["0.46", "0.44"]);
    // 撤单已发出时原价回归也不得撤回撤单或重复加挂。
    ctx.pricing = common::context(0.53, 0.53).pricing;
    assert!(strategy.decide(&ctx).unwrap().is_empty());
    assert_eq!(strategy.cancel_orders(), ["0.46", "0.44"]);
    let cancel = common::update(Status::Canceled, "0.46", 101);
    assert!(strategy.apply_order_update(&cancel).unwrap());
    assert!(!strategy.apply_order_update(&cancel).unwrap());
    ctx.execution.pending_yes_qty = 20.;
    ctx.pricing = common::context(0.54, 0.54).pricing;
    assert_eq!(prices(&strategy.decide(&ctx).unwrap(), Outcome::Yes), [51]);
}

#[test]
fn improves_and_lowers_in_parallel_without_replacing_shared_prices() {
    for (before, after, removed, added) in [(0.53, 0.54, "0.46", 51), (0.54, 0.53, "0.51", 46)] {
        let mut strategy = maker(5);
        for order in strategy.decide(&book(before, 0.50, 0.52)).unwrap() {
            let id = order.limit_price.unwrap().to_string();
            strategy.register_order(&id, &order).unwrap();
            strategy
                .on_order_update(&common::update(Status::Accepted, &id, 1))
                .unwrap();
        }
        let orders = strategy.decide(&book(after, 0.50, 0.52)).unwrap();
        assert_eq!(prices(&orders, Outcome::Yes), [added]);
        let mut expected = vec![removed];
        if before == 0.53 {
            // 同一轮 NO 的第五档也离开了目标集合。
            expected.push("0.44");
        }
        assert_eq!(strategy.cancel_orders(), expected);
    }
}

#[test]
fn price_can_reenter_before_ack_and_partial_fills_are_not_topped_up() {
    let mut strategy = maker(1);
    let mut ctx = book(0.54, 0.50, 0.52);
    let order = strategy.decide(&ctx).unwrap().remove(0);
    strategy.register_order("a", &order).unwrap();
    assert!(strategy.decide(&book(0.50, 0.50, 0.52)).unwrap().is_empty());
    assert!(strategy.cancel_orders().is_empty());
    assert!(strategy.decide(&ctx).unwrap().is_empty());
    let ack = common::update(Status::Accepted, "a", 100);
    assert!(strategy.apply_order_update(&ack).unwrap());
    assert!(!strategy.apply_order_update(&ack).unwrap());
    assert!(strategy.cancel_orders().is_empty());
    let mut fill = common::update(Status::PartiallyFilled, "a", 120);
    fill.filled_quantity = 2.;
    assert!(strategy.apply_order_update(&fill).unwrap());
    assert!(!strategy.apply_order_update(&ack).unwrap());
    ctx.execution.yes_position_qty = 2.;
    ctx.execution.pending_yes_qty = 3.;
    assert!(strategy.decide(&ctx).unwrap().is_empty());
    assert_eq!(strategy.recheck_limits(&ctx.execution)[0], 5.);
    let saved = strategy.snapshot_state();
    let mut restored = maker(1);
    restored.restore_state(saved).unwrap();
    fill.filled_quantity = 5.;
    fill.status = Status::Filled;
    assert!(restored.apply_order_update(&fill).unwrap());
    ctx.execution.yes_position_qty = 5.;
    ctx.execution.pending_yes_qty = 0.;
    assert_eq!(restored.decide(&ctx).unwrap(), [order]);
}

#[test]
fn opposite_orders_block_self_trade_even_during_cancel_and_slugs_are_isolated() {
    let mut strategy = maker(5);
    let old = strategy.decide(&book(0.60, 0.50, 0.52)).unwrap().remove(0);
    strategy.register_order("a", &old).unwrap();
    let mut next = book(0.35, 0.47, 0.49);
    assert_eq!(prices(&strategy.decide(&next).unwrap(), Outcome::No), [48]);
    assert!(strategy.observe_order_id("market", "a", false));
    strategy.decide(&next).unwrap();
    assert_eq!(strategy.cancel_orders(), ["a"]);
    next.market.market_id = "next".into();
    next.execution.market_id = "next".into();
    next.pricing.market_id = "next".into();
    assert_eq!(
        prices(&strategy.decide(&next).unwrap(), Outcome::No),
        [52, 51, 50, 49, 48]
    );
}

#[test]
fn opposite_fill_in_same_batch_as_ack_can_restore_a_pending_price() {
    let mut strategy = Maker::new(Config {
        levels: 3,
        start_edge: 0.,
        ..Default::default()
    })
    .unwrap();
    let mut ctx = book(0.735, 0.71, 0.74);
    ctx.execution.yes_position_qty = 35.65;
    let orders = strategy.decide(&ctx).unwrap();
    assert_eq!(prices(&orders, Outcome::Yes), [72, 71]);
    strategy.register_order("b", &orders[1]).unwrap();
    ctx.market.yes_bid = 0.72;
    ctx.market.no_ask = 0.28;
    strategy.decide(&ctx).unwrap();
    assert!(strategy.retiring_orders().any(|o| o.client_order_id == "b"));
    assert!(
        strategy
            .apply_order_update(&common::update(Status::Accepted, "b", 100))
            .unwrap()
    );
    ctx.execution.no_position_qty = 5.;
    let orders = strategy.decide(&ctx).unwrap();
    assert_eq!(prices(&orders, Outcome::Yes), [73, 72]);
    assert!(strategy.cancel_orders().is_empty());
}

#[test]
fn late_fill_after_removed_does_not_release_or_overwrite_the_replacement() {
    let mut strategy = maker(5);
    let mut ctx = book(0.60, 0.50, 0.52);
    ctx.execution.yes_position_qty = 45.;
    let quote = strategy.decide(&ctx).unwrap().remove(0);
    strategy.register_order("old", &quote).unwrap();
    strategy.observe_order_id("market", "old", false);
    strategy.retire_all();
    assert!(strategy.decide(&ctx).unwrap().is_empty());
    let removed = common::update(Status::Canceled, "old", 100);
    assert!(strategy.apply_order_update(&removed).unwrap());
    assert_eq!(strategy.decide(&ctx).unwrap(), std::slice::from_ref(&quote));
    strategy.register_order("new", &quote).unwrap();
    strategy.observe_order_id("market", "new", false);
    let mut late = common::update(Status::Filled, "old", 200);
    late.filled_quantity = 5.;
    assert!(!strategy.apply_order_update(&late).unwrap());
    // 旧单成交由权威账户入账。新单仍占 5 份，先撤它，不能再补单。
    ctx.execution.yes_position_qty += 5.;
    assert_eq!(strategy.recheck_limits(&ctx.execution)[0], 55.);
    assert_eq!(strategy.cancel_orders(), ["new"]);
    assert!(strategy.decide(&ctx).unwrap().is_empty());
}

#[test]
fn suppresses_only_the_rejected_price_on_the_original_book() {
    let mut strategy = maker(3);
    let ctx = book(0.60, 0.50, 0.52);
    let order = strategy.decide(&ctx).unwrap().remove(0);
    strategy.suppress_rejected_quote(&order, true);
    assert_eq!(
        prices(&strategy.decide(&ctx).unwrap(), Outcome::Yes),
        [50, 49]
    );
    assert_eq!(
        prices(
            &strategy.decide(&book(0.60, 0.50, 0.53)).unwrap(),
            Outcome::Yes
        ),
        [51, 50, 49]
    );
}

#[test]
fn validates_configuration_and_keeps_full_depth_until_expiry() {
    for levels in [0, 2, 4, 6] {
        assert!(
            Config {
                levels,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }
    for start_edge in [-0.01, 1., f64::NAN] {
        assert!(
            Config {
                start_edge,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }
    let mut strategy = Maker::new(Config {
        start_edge: 0.,
        ..Default::default()
    })
    .unwrap();
    let mut ctx = book(0.50, 0.50, 0.51);
    ctx.market.timestamp_ns = ctx.market.expiry_ns - 1;
    let orders = strategy.decide(&ctx).unwrap();
    assert_eq!(prices(&orders, Outcome::Yes), [50, 49, 48, 47, 46]);
    assert_eq!(prices(&orders, Outcome::No), [49, 48, 47, 46, 45]);
    strategy.register_order("a", &orders[0]).unwrap();
    strategy.observe_order_id("market", "a", false);
    ctx.market.timestamp_ns += 1;
    assert!(strategy.decide(&ctx).unwrap().is_empty());
    assert_eq!(strategy.cancel_orders(), ["a"]);
}

#[test]
fn pending_cancels_count_towards_ten_orders_even_with_opposite_inventory() {
    let mut strategy = maker(5);
    for i in 0..3 {
        let bid = 0.4 + 0.05 * f64::from(i);
        let mut ctx = book(bid + 0.03, bid, bid + 0.01);
        ctx.execution.no_position_qty = 50.;
        let intents = strategy.decide(&ctx).unwrap();
        assert_eq!(
            prices(&intents, Outcome::Yes).len(),
            if i < 2 { 5 } else { 0 }
        );
        for order in intents {
            let id = order.limit_price.unwrap().to_string();
            strategy.register_order(&id, &order).unwrap();
            strategy.observe_order_id("market", &id, false);
        }
    }
    assert_eq!(strategy.cancel_orders().len(), 10);
}
