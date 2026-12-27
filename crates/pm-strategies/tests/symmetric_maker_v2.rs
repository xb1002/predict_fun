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
    ctx.market.min_order_quantity = Some(0.01);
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
fn final_level_can_be_smaller_and_budget_is_shared_across_both_sides() {
    let mut strategy = maker(5);
    let mut ctx = book(0.30, 0.21, 0.22);
    assert_eq!(
        prices(&strategy.decide(&ctx).unwrap(), Outcome::Yes),
        [21, 20]
    );
    ctx.execution.yes_position_qty = 40.1;
    assert_eq!(prices(&strategy.decide(&ctx).unwrap(), Outcome::Yes), [21]);
    ctx.execution.yes_position_qty = 45.1;
    let tail = strategy.decide(&ctx).unwrap();
    assert_eq!(prices(&tail, Outcome::Yes), [21]);
    assert_eq!(tail[0].quantity, 4.9);
    let mut ctx = book(0.6, 0.5, 0.51);
    ctx.execution.yes_position_qty = 42.5;
    let orders = strategy.decide(&ctx).unwrap();
    assert_eq!(prices(&orders, Outcome::Yes), [50, 49]);
    assert_eq!((orders[0].quantity, orders[1].quantity), (5., 2.5));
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
fn partial_fill_keeps_its_queue_then_requotes_only_the_available_room() {
    let mut maker = Maker::new(Config {
        levels: 1,
        net_cap: 5.,
        max_inflight_per_side: 2,
        ..Default::default()
    })
    .unwrap();
    let mut ctx = book(0.5, 0.54, 0.55);
    let order = maker.decide(&ctx).unwrap().remove(0);
    assert_eq!((order.outcome, order.quantity), (Outcome::No, 5.));
    maker.register_order("first", &order).unwrap();
    let mut fill = common::update(Status::PartiallyFilled, "first", 100);
    fill.filled_quantity = 1.8181818181818181;
    maker.on_order_update(&fill).unwrap();
    ctx.execution.no_position_qty = fill.filled_quantity;
    ctx.execution.pending_no_qty = 5. - fill.filled_quantity;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert!(maker.cancel_orders().is_empty());

    ctx.market = book(0.5, 0.55, 0.56).market;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["first"]);
    let mut removed = common::update(Status::Canceled, "first", 110);
    removed.filled_quantity = fill.filled_quantity;
    maker.on_order_update(&removed).unwrap();
    ctx.execution.pending_no_qty = 0.;
    let replacement = maker.decide(&ctx).unwrap().remove(0);
    assert_eq!(
        (replacement.limit_price, replacement.quantity),
        (Some(0.44), 3.18)
    );
    maker.register_order("new", &replacement).unwrap();
    maker.observe_order_id("market", "new", false);
    assert!(maker.decide(&ctx).unwrap().is_empty());
    ctx.execution.no_position_qty += 0.5;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["new"]);
}

#[test]
fn residual_quote_respects_notional_precision_and_directional_reservations() {
    let mut maker = Maker::new(Config {
        levels: 1,
        net_cap: 5.,
        ..Default::default()
    })
    .unwrap();
    let mut ctx = book(0.40, 0.31, 0.32);
    ctx.execution.yes_position_qty = 1.8181818181818181;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    ctx.market = book(0.40, 0.32, 0.33).market;
    let order = maker.decide(&ctx).unwrap().remove(0);
    assert_eq!(order.quantity, 3.18);
    ctx.execution.pending_yes_qty = 0.1;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    let mut ctx = DecisionContext {
        execution: ctx.execution,
        ..book(0.60, 0.50, 0.51)
    };
    ctx.execution.rollback_yes_qty = 0.2;
    assert_eq!(maker.decide(&ctx).unwrap()[0].quantity, 2.88);
    ctx.market.min_order_quantity = Some(3.);
    assert!(maker.decide(&ctx).unwrap().is_empty());
    ctx.market.min_order_quantity = Some(0.01);
    ctx.market.quantity_increment = Some(0.1);
    assert_eq!(maker.decide(&ctx).unwrap()[0].quantity, 2.8);
    ctx.pricing = book(0.40, 0.50, 0.51).pricing;
    let opposite = maker.decide(&ctx).unwrap().remove(0);
    assert_eq!((opposite.outcome, opposite.quantity), (Outcome::No, 5.));
    let mut oversized = opposite;
    oversized.quantity = 5.01;
    assert!(maker.register_order("bad", &oversized).is_err());
    ctx.market.quantity_increment = Some(-0.1);
    assert!(maker.decide(&ctx).unwrap().is_empty());
}

#[test]
fn kept_partial_below_one_dollar_neither_blocks_the_next_price_nor_gets_topped_up() {
    let mut strategy = maker(3);
    let mut ctx = book(0.60, 0.50, 0.51);
    ctx.execution.yes_position_qty = 40.;
    let quotes = strategy.decide(&ctx).unwrap();
    strategy.register_order("partial", &quotes[0]).unwrap();
    let mut filled = common::update(Status::PartiallyFilled, "partial", 100);
    filled.filled_quantity = 4.75;
    strategy.on_order_update(&filled).unwrap();
    ctx.execution.yes_position_qty += 4.75;
    ctx.execution.pending_yes_qty = 0.25;
    let remaining = strategy.decide(&ctx).unwrap();
    assert_eq!(prices(&remaining, Outcome::Yes), [49]);
    assert_eq!(remaining[0].quantity, 5.);
    assert!(strategy.cancel_orders().is_empty());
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
fn first_ack_checks_the_latest_book_once_and_preserves_retirement() {
    for returns in [true, false] {
        let mut strategy = maker(1);
        let ctx = book(0.54, 0.50, 0.52);
        let id = &ctx.market.market_id;
        let order = strategy.decide(&ctx).unwrap().remove(0);
        strategy.register_order("a", &order).unwrap();
        strategy.decide(&book(0.50, 0.50, 0.52)).unwrap();
        if returns {
            strategy.decide(&ctx).unwrap();
        }
        assert!(strategy.observe_order_id(id, "a", false));
        assert!(strategy.reconcile_acknowledgements(id, ctx.market.timestamp_ns));
        assert_eq!(strategy.cancel_orders().is_empty(), returns);
        assert!(!strategy.observe_order_id(id, "a", false));
        assert!(!strategy.reconcile_acknowledgements(id, ctx.market.timestamp_ns));
    }
}

#[test]
fn local_ack_requires_clean_capacity_and_current_targets() {
    let ctx = book(0.54, 0.50, 0.52);
    let id = &ctx.market.market_id;
    let mut strategy = maker(3);
    let orders = strategy.decide(&ctx).unwrap();
    strategy.register_order("a", &orders[0]).unwrap();
    strategy.register_order("b", &orders[1]).unwrap();
    strategy.register_order("c", &orders[2]).unwrap();
    assert!(strategy.observe_order_id(id, "a", false));
    assert!(!strategy.reconcile_acknowledgements(id, ctx.market.timestamp_ns));
    assert!(strategy.decide(&ctx).unwrap().is_empty());
    let ack = common::update(Status::Accepted, "b", 100);
    assert!(strategy.apply_order_update(&ack).unwrap());
    assert!(!strategy.reconcile_acknowledgements(id, ctx.market.expiry_ns));
    let reject = common::update(Status::Rejected, "a", 101);
    strategy.apply_order_update(&reject).unwrap();
    assert!(!strategy.reconcile_acknowledgements(id, ctx.market.timestamp_ns));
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
    let full_ladder = strategy.decide(&ctx).unwrap();
    assert_eq!(prices(&full_ladder, Outcome::Yes), [72, 71, 70]);
    assert_eq!(full_ladder[2].quantity, 4.35);
    ctx.execution.yes_position_qty = 40.;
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

fn paired_config() -> Config {
    Config {
        levels: 3,
        net_cap: 30.,
        obi_threshold: Some(0.),
        full_cap_edge: Some(0.08),
        reduce_edge: Some(0.),
        min_pair_profit: Some(0.01),
        ..Default::default()
    }
}

fn quotes(strategy: &mut Maker, ctx: &DecisionContext) -> Vec<(Outcome, u32, f64)> {
    strategy
        .decide(ctx)
        .unwrap()
        .iter()
        .map(|o| {
            (
                o.outcome,
                (100. * o.limit_price.unwrap()).round() as u32,
                o.quantity,
            )
        })
        .collect()
}

fn batch_config(levels: usize) -> Config {
    Config {
        levels: 1,
        opening_batch_levels: Some(levels),
        net_cap: 5.,
        max_open_exposure: Some(15.),
        side_cap: Some(15.),
        max_inflight_per_side: 3,
        obi_threshold: Some(0.),
        reduce_edge: Some(0.02),
        reduce_levels: Some(1),
        flat_tolerance_qty: Some(1.),
        ..Default::default()
    }
}

fn batch_maker(levels: usize) -> Maker {
    Maker::new(batch_config(levels)).unwrap()
}

fn batch_book(fair: f64) -> DecisionContext {
    let mut ctx = book(fair, 0.50, 0.51);
    ctx.market.spot_obi = Some(0.1);
    ctx
}

#[test]
fn opening_batch_checks_each_tick_even_across_the_local_ask() {
    for (n, fair, expected) in [
        (2, 0.55, &[50, 51][..]),
        (3, 0.55, &[50, 51, 52]),
        (3, 0.5499, &[50, 51]),
        (3, 0.53, &[50]),
        (3, 0.5299, &[]),
    ] {
        let orders = batch_maker(n).decide(&batch_book(fair)).unwrap();
        assert_eq!(prices(&orders, Outcome::Yes), expected);
        assert!(orders.iter().all(|o| o.post_only
            && o.quantity == 5.
            && o.time_in_force == pm_contracts::TimeInForce::Gtc
            && o.edge.unwrap() >= 0.03 - 1e-10));
    }
    let mut ctx = book(0.45, 0.49, 0.50);
    let mut maker = batch_maker(3);
    assert!(maker.decide(&ctx).unwrap().is_empty());
    ctx.market.spot_obi = Some(-0.1);
    let orders = maker.decide(&ctx).unwrap();
    assert_eq!(prices(&orders, Outcome::No), [50, 51, 52]);
    maker.suppress_rejected_quote(&orders[0], true);
    assert!(maker.decide(&ctx).unwrap().is_empty());
}

#[test]
fn opening_batch_only_spends_available_full_lots_in_bid_order() {
    let mut maker = batch_maker(3);
    let mut ctx = batch_book(0.55);
    for (yes, no, expected) in [
        (5., 5., &[50, 51][..]),
        (5.01, 5.02, &[50]),
        (10., 10., &[50]),
        (10.01, 10., &[]),
        (2., 0., &[]),
    ] {
        ctx.execution.yes_position_qty = yes;
        ctx.execution.no_position_qty = no;
        let orders = maker.decide(&ctx).unwrap();
        assert_eq!(prices(&orders, Outcome::Yes), expected);
        assert!(orders.iter().all(|o| o.quantity == 5.));
    }
    let mut ctx = batch_book(0.55);
    ctx.execution.pending_yes_qty = 0.5;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    ctx.execution.pending_yes_qty = 0.;
    ctx.execution.rollback_yes_qty = 0.5;
    assert_eq!(prices(&maker.decide(&ctx).unwrap(), Outcome::Yes), [50, 51]);
    ctx.execution.free_collateral = 5.04;
    assert_eq!(quotes(&mut maker, &ctx), [(Outcome::Yes, 50, 5.)]);
}

fn active_batch() -> Maker {
    let mut maker = batch_maker(3);
    let orders = maker.decide(&batch_book(0.55)).unwrap();
    assert_eq!(orders.len(), 3);
    for (id, order) in ["a", "b", "c"].into_iter().zip(&orders) {
        maker.register_order(id, order).unwrap();
        maker.observe_order_id("market", id, false);
    }
    maker
}

#[test]
fn opening_batch_caps_potential_net_separately_from_gross_holdings() {
    let mut maker = Maker::new(Config {
        max_open_exposure: Some(10.),
        ..batch_config(3)
    })
    .unwrap();
    let mut ctx = batch_book(0.55);
    assert_eq!(prices(&maker.decide(&ctx).unwrap(), Outcome::Yes), [50, 51]);
    ctx.execution.yes_position_qty = 1.;
    assert_eq!(quotes(&mut maker, &ctx), [(Outcome::Yes, 50, 5.)]);
    ctx.execution.no_position_qty = 1.;
    assert_eq!(prices(&maker.decide(&ctx).unwrap(), Outcome::Yes), [50, 51]);
    maker
        .restore_state(active_batch().snapshot_state())
        .unwrap();
    maker.recheck_limits(&batch_book(0.55).execution);
    assert_eq!(maker.cancel_orders().len(), 3);
}

#[test]
fn opening_batch_rejection_and_edge_loss_are_handled_per_price() {
    let ctx = batch_book(0.55);
    let mut maker = active_batch();
    let orders = batch_maker(3).decide(&ctx).unwrap();
    maker
        .on_order_update(&common::update(Status::Rejected, "c", 100))
        .unwrap();
    maker.suppress_rejected_quote(&orders[2], true);
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert!(maker.cancel_orders().is_empty());
    assert!(maker.decide(&batch_book(0.53)).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["b"]);
    for id in ["a", "b"] {
        maker
            .on_order_update(&common::update(Status::Canceled, id, 110))
            .unwrap();
    }
    assert_eq!(prices(&maker.decide(&ctx).unwrap(), Outcome::Yes), [50, 51]);
    let mut moved = ctx;
    moved.market.yes_ask = 0.52;
    moved.market.no_bid = 0.48;
    assert_eq!(
        prices(&maker.decide(&moved).unwrap(), Outcome::Yes),
        [50, 51, 52]
    );
}

#[test]
fn opening_batch_keeps_shared_prices_without_chasing_or_refilling() {
    let mut maker = active_batch();
    let mut ctx = book(0.56, 0.51, 0.52);
    ctx.market.spot_obi = Some(0.1);
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["a"]);
    maker
        .on_order_update(&common::update(Status::Canceled, "a", 100))
        .unwrap();
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert!(maker.cancel_orders().is_empty());
    ctx.market.spot_obi = None;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    let mut canceled = maker.cancel_orders();
    canceled.sort();
    assert_eq!(canceled, ["b", "c"]);
}

#[test]
fn opening_batch_retires_all_remaining_lots_on_aggregate_partial_fills() {
    let mut maker = active_batch();
    let mut ctx = batch_book(0.55);
    let mut fill = common::update(Status::PartiallyFilled, "a", 100);
    fill.filled_quantity = 2.;
    maker.on_order_update(&fill).unwrap();
    ctx.execution.yes_position_qty = 2.;
    ctx.execution.pending_yes_qty = 13.;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert!(maker.cancel_orders().is_empty());
    let mut restored = batch_maker(3);
    restored.restore_state(maker.snapshot_state()).unwrap();
    let mut fill = common::update(Status::PartiallyFilled, "b", 110);
    fill.filled_quantity = 3.;
    restored.on_order_update(&fill).unwrap();
    ctx.execution.yes_position_qty = 5.;
    ctx.execution.pending_yes_qty = 10.;
    restored.recheck_limits(&ctx.execution);
    assert_eq!(restored.cancel_orders(), ["a", "b", "c"]);
}

#[test]
fn opening_batch_books_racing_fills_and_only_quotes_the_reduction_side() {
    let mut maker = active_batch();
    let mut ctx = batch_book(0.55);
    for (i, id) in ["a", "b", "c"].into_iter().enumerate() {
        let mut fill = common::update(Status::Filled, id, 100);
        fill.filled_quantity = 5.;
        maker.on_order_update(&fill).unwrap();
        ctx.execution.yes_position_qty += 5.;
        ctx.execution.pending_yes_qty = 15. - ctx.execution.yes_position_qty;
        maker.recheck_limits(&ctx.execution);
        assert_eq!(maker.cancel_orders().len(), 2 - i);
        assert!(maker.decide(&ctx).unwrap().is_empty());
    }
    let mut close = book(0.47, 0.48, 0.49);
    close.execution = ctx.execution;
    assert_eq!(quotes(&mut maker, &close), [(Outcome::No, 51, 5.)]);
}

#[test]
fn flat_tolerance_switches_both_sides_to_opening_without_releasing_inventory() {
    use Outcome::{No, Yes};
    let cfg = Config {
        levels: 1,
        net_cap: 5.,
        side_cap: Some(15.),
        max_inflight_per_side: 1,
        obi_threshold: Some(0.),
        reduce_edge: Some(0.02),
        flat_tolerance_qty: Some(1.),
        ..Default::default()
    };
    let mut ctx = book(0.50, 0.46, 0.54);
    ctx.market.spot_obi = Some(0.1);
    ctx.execution.yes_position_qty = 5.0134600730244925;
    ctx.execution.no_position_qty = 5.025;
    let mut legacy = Maker::new(Config {
        flat_tolerance_qty: None,
        ..cfg.clone()
    })
    .unwrap();
    assert!(legacy.decide(&ctx).unwrap().is_empty());
    let mut maker = Maker::new(cfg).unwrap();
    assert_eq!(quotes(&mut maker, &ctx), [(Yes, 47, 5.)]);
    ctx.market.spot_obi = Some(-0.1);
    assert_eq!(quotes(&mut maker, &ctx), [(No, 47, 4.98)]);
    ctx.execution.pending_no_qty = 1.;
    assert_eq!(quotes(&mut maker, &ctx), [(No, 47, 3.98)]);
    ctx.execution.pending_no_qty = 0.;
    ctx.execution.yes_position_qty = 12.;
    ctx.execution.no_position_qty = 11.;
    assert_eq!(quotes(&mut maker, &ctx), [(No, 47, 4.)]);
    ctx.market.spot_obi = None;
    assert!(maker.decide(&ctx).unwrap().is_empty());
}

#[test]
fn one_share_is_flat_but_larger_residuals_keep_the_reduction_rules() {
    let mut maker = Maker::new(Config {
        levels: 1,
        net_cap: 5.,
        obi_threshold: Some(0.),
        reduce_edge: Some(0.02),
        flat_tolerance_qty: Some(1.),
        ..Default::default()
    })
    .unwrap();
    let mut ctx = book(0.50, 0.46, 0.54);
    ctx.market.spot_obi = Some(0.1);
    ctx.execution.no_position_qty = 1.;
    let opening = maker.decide(&ctx).unwrap().remove(0);
    assert_eq!(opening.threshold, Some(0.03));
    assert_eq!(opening.quantity, 5.);
    ctx.execution.no_position_qty = 1.00001;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    ctx.execution.no_position_qty = 2.5;
    ctx.market.spot_obi = None;
    let reduction = maker.decide(&ctx).unwrap().remove(0);
    assert_eq!(reduction.threshold, Some(0.02));
    assert_eq!(reduction.quantity, 2.5);
    maker.register_order("reduce", &reduction).unwrap();
    maker.observe_order_id("market", "reduce", false);
    ctx.execution.no_position_qty = 1.;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["reduce"]);
}

#[test]
fn single_level_caps_each_outcome_even_when_fully_paired() {
    use Outcome::{No, Yes};
    let cfg = Config {
        levels: 1,
        net_cap: 5.,
        side_cap: Some(15.),
        max_inflight_per_side: 1,
        obi_threshold: Some(0.),
        reduce_edge: Some(0.03),
        reduce_levels: Some(1),
        ..Default::default()
    };
    for cap in [4.99, f64::INFINITY, f64::NAN] {
        assert!(
            Config {
                side_cap: Some(cap),
                ..cfg.clone()
            }
            .validate()
            .is_err()
        );
    }
    let mut maker = Maker::new(cfg).unwrap();
    let mut ctx = book(0.50, 0.43, 0.57);
    ctx.market.spot_obi = Some(0.1);
    ctx.execution.yes_position_qty = 12.;
    ctx.execution.no_position_qty = 12.;
    assert_eq!(quotes(&mut maker, &ctx), [(Yes, 44, 3.)]);
    ctx.market.spot_obi = Some(-0.1);
    assert_eq!(quotes(&mut maker, &ctx), [(No, 44, 3.)]);
    ctx.execution.yes_position_qty = 15.;
    ctx.market.spot_obi = Some(0.1);
    assert_eq!(quotes(&mut maker, &ctx), [(No, 44, 3.)]);
    ctx.execution.no_position_qty = 15.;
    ctx.market.spot_obi = Some(0.);
    assert!(maker.decide(&ctx).unwrap().is_empty());
}

#[test]
fn reduction_can_cross_the_side_cap_but_not_flat_even_after_ack() {
    let mut maker = Maker::new(Config {
        opening_batch_levels: None,
        ..batch_config(2)
    })
    .unwrap();
    let mut ctx = book(0.50, 0.46, 0.54);
    // 5628536 两笔买跌在撤单回执之后才收到成交，涨侧也已超过 15 份。
    ctx.execution.yes_position_qty = 15.030359672131148;
    ctx.execution.no_position_qty = 20.024430061198018;
    let orders = maker.decide(&ctx).unwrap();
    assert_eq!(orders.len(), 1);
    let order = &orders[0];
    assert_eq!(order.outcome, Outcome::Yes);
    assert_eq!(order.threshold, Some(0.02));
    assert_eq!(order.quantity, 4.99);
    maker.register_order("close", order).unwrap();
    ctx.execution.pending_yes_qty = 4.99;
    maker.recheck_limits(&ctx.execution);
    assert!(maker.retiring_orders().next().is_none());
    maker.observe_order_id("market", "close", false);
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert!(maker.cancel_orders().is_empty());

    // 另一笔迟到成交让原单越过平仓点，待撤期间不能再用这部分额度。
    ctx.execution.yes_position_qty += 1.;
    maker.recheck_limits(&ctx.execution);
    assert_eq!(maker.cancel_orders(), ["close"]);
    assert!(maker.decide(&ctx).unwrap().is_empty());
}

#[test]
fn over_cap_reduction_reserves_pending_and_rollback_but_never_opens() {
    let cfg = Config {
        levels: 1,
        net_cap: 5.,
        side_cap: Some(15.),
        reduce_edge: Some(0.02),
        flat_tolerance_qty: Some(1.),
        ..Default::default()
    };
    let mut maker = Maker::new(cfg.clone()).unwrap();
    let mut ctx = book(0.50, 0.46, 0.54);
    ctx.execution.yes_position_qty = 20.;
    ctx.execution.no_position_qty = 14.99;
    ctx.execution.pending_no_qty = 1.;
    ctx.execution.rollback_no_qty = 0.5;
    ctx.execution.pending_reduce_yes_qty = 0.5;
    assert_eq!(quotes(&mut maker, &ctx), [(Outcome::No, 47, 3.01)]);
    ctx.execution.no_position_qty = 15.;
    ctx.execution.pending_no_qty = 0.;
    ctx.execution.rollback_no_qty = 0.;
    ctx.execution.pending_reduce_yes_qty = 0.;
    let mut ordinary = Maker::new(Config {
        reduce_edge: None,
        flat_tolerance_qty: None,
        ..cfg
    })
    .unwrap();
    assert!(ordinary.decide(&ctx).unwrap().is_empty());
    ctx.execution.yes_position_qty = 16.;
    assert!(maker.decide(&ctx).unwrap().is_empty());
}

#[test]
fn capped_maker_funds_the_reduction_before_opening() {
    let mut maker = Maker::new(Config {
        levels: 1,
        net_cap: 5.,
        side_cap: Some(15.),
        reduce_edge: Some(0.02),
        ..Default::default()
    })
    .unwrap();
    let mut ctx = book(0.50, 0.46, 0.54);
    ctx.execution.yes_position_qty = 2.5;
    ctx.execution.free_collateral = 1.2;
    assert_eq!(quotes(&mut maker, &ctx), [(Outcome::No, 47, 2.5)]);
    ctx.execution.free_collateral = 1.;
    assert!(maker.decide(&ctx).unwrap().is_empty());
}

#[test]
fn side_cap_reserves_external_orders_and_retires_over_limit_quotes_before_ack() {
    let mut maker = Maker::new(Config {
        side_cap: Some(15.),
        net_cap: 15.,
        levels: 3,
        ..Default::default()
    })
    .unwrap();
    let mut ctx = book(0.65, 0.50, 0.51);
    ctx.execution.yes_position_qty = 7.;
    ctx.execution.no_position_qty = 7.;
    ctx.execution.pending_yes_qty = 4.;
    ctx.execution.rollback_yes_qty = 1.;
    let orders = maker.decide(&ctx).unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].quantity, 3.);
    maker.register_order("waiting", &orders[0]).unwrap();
    ctx.execution.pending_yes_qty = 7.;
    maker.recheck_limits(&ctx.execution);
    assert!(maker.retiring_orders().next().is_none());
    // 另一张订单迟到成交，目标价不变也不能恢复这张待撤单。
    ctx.execution.yes_position_qty += 1.;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.retiring_orders().count(), 1);
    maker.observe_order_id("market", "waiting", false);
    maker.recheck_limits(&ctx.execution);
    assert_eq!(maker.cancel_orders(), ["waiting"]);
}

#[test]
fn signed_obi_filters_and_retires_opening_orders_even_on_execution_ticks() {
    let mut ctx = book(0.50, 0.43, 0.57);
    let mut maker = Maker::new(Config {
        obi_threshold: Some(-0.1),
        levels: 1,
        ..paired_config()
    })
    .unwrap();
    use Outcome::{No, Yes};
    for (obi, sides) in [
        (None, vec![]),
        (Some(f32::NAN), vec![]),
        (Some(1.1), vec![]),
        (Some(-0.11), vec![No]),
        (Some(-0.1), vec![Yes, No]),
        (Some(0.), vec![Yes, No]),
        (Some(0.1), vec![Yes, No]),
        (Some(0.11), vec![Yes]),
    ] {
        ctx.market.spot_obi = obi;
        let orders = maker.decide(&ctx).unwrap();
        assert_eq!(orders.iter().map(|o| o.outcome).collect::<Vec<_>>(), sides);
    }
    ctx.market.spot_age_ns = 500_000_000;
    let order = maker.decide(&ctx).unwrap().remove(0);
    maker.register_order("y", &order).unwrap();
    maker.observe_order_id("market", "y", false);
    ctx.execution.timestamp_ns += 1;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["y"]);
}

#[test]
fn dynamic_budget_counts_the_best_prices_and_skips_too_small_levels() {
    let mut ctx = book(0.53, 0.50, 0.51);
    ctx.market.spot_obi = Some(0.4);
    let mut maker = Maker::new(Config {
        net_cap: 15.,
        levels: 5,
        ..paired_config()
    })
    .unwrap();
    use Outcome::Yes;
    // 价格 0.50 到 0.46 的累计限额依次为 5、7、9、11、13 份。
    assert_eq!(
        quotes(&mut maker, &ctx),
        [(Yes, 50, 5.), (Yes, 48, 4.), (Yes, 46, 4.)]
    );
    ctx.execution.pending_yes_qty = 3.5;
    assert_eq!(quotes(&mut maker, &ctx), [(Yes, 49, 3.5), (Yes, 47, 4.)]);
    ctx.execution.pending_yes_qty = 0.;
    ctx.execution.yes_position_qty = 2.817;
    assert_eq!(
        quotes(&mut maker, &ctx),
        [(Yes, 50, 2.18), (Yes, 48, 4.), (Yes, 46, 4.)]
    );
    ctx.execution.yes_position_qty = 5.;
    assert_eq!(quotes(&mut maker, &ctx), [(Yes, 48, 4.), (Yes, 46, 4.)]);
    let mut full = book(0.58, 0.50, 0.51);
    full.market.spot_obi = Some(0.4);
    assert_eq!(
        quotes(&mut maker, &full),
        [(Yes, 50, 5.), (Yes, 49, 5.), (Yes, 48, 5.)]
    );
}

#[test]
fn live_or_retiring_higher_prices_are_counted_once_until_removed() {
    let mut ctx = book(0.54, 0.51, 0.52);
    ctx.market.spot_obi = Some(0.5);
    let mut maker = Maker::new(paired_config()).unwrap();
    let old = maker.decide(&ctx).unwrap().remove(0);
    maker.register_order("old", &old).unwrap();
    maker.observe_order_id("market", "old", false);
    ctx.execution.pending_yes_qty = 5.;
    assert_eq!(prices(&maker.decide(&ctx).unwrap(), Outcome::Yes), [50, 49]);
    let mut moved = book(0.53, 0.50, 0.51);
    moved.market.spot_obi = Some(0.5);
    moved.execution.pending_yes_qty = 5.;
    assert_eq!(
        prices(&maker.decide(&moved).unwrap(), Outcome::Yes),
        [49, 48]
    );
    assert_eq!(maker.cancel_orders(), ["old"]);
    maker
        .apply_order_update(&common::update(Status::Canceled, "old", 1))
        .unwrap();
    moved.execution.pending_yes_qty = 0.;
    assert_eq!(
        prices(&maker.decide(&moved).unwrap(), Outcome::Yes),
        [50, 49, 48]
    );
}

#[test]
fn post_only_rejection_on_the_same_book_also_blocks_a_resized_quote() {
    let mut ctx = book(0.53, 0.50, 0.51);
    ctx.market.spot_obi = Some(0.5);
    let mut maker = Maker::new(paired_config()).unwrap();
    let order = maker.decide(&ctx).unwrap().remove(0);
    maker.suppress_rejected_quote(&order, true);
    ctx.execution.yes_position_qty = 1.;
    assert_eq!(prices(&maker.decide(&ctx).unwrap(), Outcome::Yes), [49, 48]);
    ctx.market.yes_ask = 0.52;
    assert_eq!(maker.decide(&ctx).unwrap()[0].quantity, 4.);
}

#[test]
fn december_5073286_adds_yes_and_pairs_no_from_the_same_snapshot() {
    // 五日基准，1796634160100095463 ns，净 YES 10 份。
    let mut ctx = book(0.5528638645738524, 0.51, 0.58);
    ctx.market.spot_obi = Some(0.08568429);
    ctx.execution.yes_position_qty = 17.;
    ctx.execution.no_position_qty = 7.;
    ctx.execution.unpaired_max_cost = Some(0.23);
    let mut maker = Maker::new(paired_config()).unwrap();
    use Outcome::{No, Yes};
    assert_eq!(
        quotes(&mut maker, &ctx),
        [(Yes, 50, 5.), (Yes, 49, 5.), (No, 43, 5.), (No, 42, 5.)]
    );
    ctx.market.spot_obi = None;
    assert_eq!(quotes(&mut maker, &ctx), [(No, 43, 5.), (No, 42, 5.)]);
    ctx.execution.unpaired_max_cost = Some(0.57);
    assert_eq!(quotes(&mut maker, &ctx), [(No, 42, 5.), (No, 41, 5.)]);
    ctx.execution.unpaired_max_cost = None;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    let mut no_floor = Maker::new(Config {
        min_pair_profit: None,
        reduce_levels: Some(1),
        ..paired_config()
    })
    .unwrap();
    assert_eq!(quotes(&mut no_floor, &ctx), [(No, 43, 5.)]);
    let mut by_edge = Maker::new(Config {
        reduce_edge: Some(0.03),
        min_pair_profit: None,
        ..paired_config()
    })
    .unwrap();
    assert_eq!(quotes(&mut by_edge, &ctx), [(No, 41, 5.), (No, 40, 5.)]);
}

#[test]
fn reduction_cannot_cross_flat_or_spend_unconfirmed_or_canceling_inventory() {
    let mut ctx = book(0.5, 0.45, 0.51);
    ctx.execution.no_position_qty = 9.;
    ctx.execution.unpaired_max_cost = Some(0.53);
    let mut maker = Maker::new(paired_config()).unwrap();
    use Outcome::Yes;
    assert_eq!(quotes(&mut maker, &ctx), [(Yes, 46, 5.), (Yes, 45, 4.)]);
    ctx.execution.rollback_yes_qty = 2.;
    ctx.execution.pending_yes_qty = 3.49;
    let order = maker.decide(&ctx).unwrap().remove(0);
    assert_eq!(order.quantity, 3.51);
    assert_eq!(order.threshold, Some(0.));
    maker.register_order("pair", &order).unwrap();
    maker.observe_order_id("market", "pair", false);
    ctx.execution.pending_yes_qty += order.quantity;
    ctx.execution.unpaired_max_cost = Some(0.54);
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["pair"]);
    maker
        .apply_order_update(&common::update(Status::Canceled, "pair", 1))
        .unwrap();
    ctx.execution.pending_yes_qty -= order.quantity;
    assert_eq!(quotes(&mut maker, &ctx), [(Yes, 45, 3.51)]);
}

#[test]
fn switching_to_reduction_keeps_only_the_highest_fitting_orders() {
    let mut ctx = book(0.57, 0.5, 0.51);
    ctx.market.spot_obi = Some(0.5);
    let mut maker = Maker::new(paired_config()).unwrap();
    let orders = maker.decide(&ctx).unwrap();
    assert_eq!(orders.len(), 3);
    for (id, order) in ["a", "b", "c"].into_iter().zip(orders) {
        maker.register_order(id, &order).unwrap();
        maker.observe_order_id("market", id, false);
    }
    ctx.execution.no_position_qty = 10.;
    ctx.execution.unpaired_max_cost = Some(0.45);
    ctx.market.spot_obi = None;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["c"]);
    ctx.execution.no_position_qty = 4.;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["a", "b", "c"]);
}
