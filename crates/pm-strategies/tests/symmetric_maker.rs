mod common;

use pm_contracts::{ManagedStrategy, OrderEventStatus, Outcome, Strategy};
use pm_strategies::{
    SelectedStrategy, StrategyState, SymmetricMakerV1Config, SymmetricMakerV1Strategy,
};

fn two_sided_config() -> SymmetricMakerV1Config {
    SymmetricMakerV1Config {
        start_edge: 0.04,
        net_cap: 30.0,
        ..Default::default()
    }
}

fn deep_context(fair: f64, raw: f64) -> pm_contracts::DecisionContext {
    let mut ctx = common::context(fair, raw);
    ctx.market.yes_bid = 0.44;
    ctx.market.yes_ask = 0.45;
    ctx.market.no_bid = 0.55;
    ctx.market.no_ask = 0.56;
    ctx
}

fn maker_with_deep_bid() -> SymmetricMakerV1Strategy {
    let mut maker = SymmetricMakerV1Strategy::new(SymmetricMakerV1Config {
        start_edge: 0.10,
        net_cap: 10.0,
        ..Default::default()
    })
    .unwrap();
    let quote = maker.decide(&deep_context(0.50, 0.50)).unwrap().remove(0);
    assert_eq!(
        (quote.outcome, quote.limit_price),
        (Outcome::Yes, Some(0.40))
    );
    maker.register_order("yes", &quote).unwrap();
    maker
}

#[test]
fn opposite_provisional_fill_does_not_fund_a_new_quote() {
    let mut ctx = deep_context(0.50, 0.50);
    let mut maker = SymmetricMakerV1Strategy::new(SymmetricMakerV1Config {
        start_edge: 0.10,
        net_cap: 15.,
        ..Default::default()
    })
    .unwrap();
    ctx.execution.yes_position_qty = 15.;
    ctx.execution.no_position_qty = 5.;
    ctx.execution.rollback_yes_qty = 5.;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    ctx.execution.rollback_yes_qty = 0.;
    let quotes = maker.decide(&ctx).unwrap();
    assert_eq!(quotes.len(), 1);
    assert_eq!((quotes[0].outcome, quotes[0].quantity), (Outcome::Yes, 5.));
    ctx.execution.yes_position_qty = 5.;
    ctx.execution.no_position_qty = 15.;
    ctx.execution.rollback_no_qty = 5.;
    assert_eq!(maker.recheck_limits(&ctx.execution), [-10., 15.]);
}

#[test]
fn deep_bid_keeps_priority_across_the_inclusive_edge_band() {
    let mut maker = maker_with_deep_bid();
    // 未确认时也保留原单，即使较高的新报价无法满足原始 Edge。
    assert!(maker.decide(&deep_context(0.51, 0.50)).unwrap().is_empty());
    assert_eq!(maker.retiring_orders().count(), 0);
    maker
        .on_order_update(&common::update(OrderEventStatus::Accepted, "yes", 100))
        .unwrap();
    for fair in [0.50, 0.51, 0.52, 0.51] {
        assert!(maker.decide(&deep_context(fair, fair)).unwrap().is_empty());
        assert!(maker.cancel_orders().is_empty());
    }
    let improved = maker.decide(&deep_context(0.520001, 0.520001)).unwrap();
    assert_eq!(maker.cancel_orders(), ["yes"]);
    assert_eq!(improved.len(), 1);
    assert_eq!(improved[0].limit_price, Some(0.42));
}

#[test]
fn suppressed_best_bid_does_not_displace_a_valid_deep_quote() {
    let mut maker = SymmetricMakerV1Strategy::new(Default::default()).unwrap();
    let best = common::context(0.555, 0.555);
    let rejected = maker.decide(&best).unwrap().remove(0);
    maker.suppress_rejected_quote(&rejected, true);
    let deep = maker
        .decide(&common::context(0.54, 0.54))
        .unwrap()
        .remove(0);
    maker.register_order("deep", &deep).unwrap();
    assert!(maker.decide(&best).unwrap().is_empty());
    assert_eq!(maker.retiring_orders().count(), 0);
}

#[test]
fn best_bid_preempts_deep_tolerance_but_waits_for_the_same_market_limit() {
    let config = SymmetricMakerV1Config::default();
    assert_eq!(
        (config.start_edge, config.order_quantity, config.net_cap),
        (0.06, 5., 5.)
    );
    let mut maker = SymmetricMakerV1Strategy::new(config).unwrap();
    let old = maker
        .decide(&common::context(0.54, 0.54))
        .unwrap()
        .remove(0);
    assert_eq!(old.limit_price, Some(0.48));
    maker.register_order("old", &old).unwrap();

    // 原始 Edge 不足时仍保留买二。
    maker.decide(&common::context(0.555, 0.549)).unwrap();
    assert_eq!(maker.retiring_orders().count(), 0);
    let mut ctx = common::context(0.555, 0.555);
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.retiring_orders().count(), 1);
    maker
        .on_order_update(&common::update(OrderEventStatus::Accepted, "old", 100))
        .unwrap();
    assert_eq!(maker.cancel_orders(), ["old"]);
    assert!(maker.decide(&ctx).unwrap().is_empty());

    let mut next = ctx.clone();
    next.market.market_id = "next".into();
    next.execution.market_id = "next".into();
    next.pricing.market_id = "next".into();
    assert_eq!(maker.decide(&next).unwrap()[0].limit_price, Some(0.49));

    maker
        .on_order_update(&common::update(OrderEventStatus::Canceled, "old", 200))
        .unwrap();
    ctx.execution.pending_yes_qty = 5.;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    ctx.execution.pending_yes_qty = 0.;
    assert_eq!(maker.decide(&ctx).unwrap()[0].limit_price, Some(0.49));
}

#[test]
fn no_bid_improves_only_as_far_as_both_edges_allow() {
    for (raw, expected) in [(0.45, 0.49), (0.44, 0.50)] {
        let mut maker = SymmetricMakerV1Strategy::new(SymmetricMakerV1Config {
            net_cap: 10.,
            ..Default::default()
        })
        .unwrap();
        let mut ctx = common::context(0.46, 0.46);
        ctx.market.yes_bid = 0.49;
        ctx.market.yes_ask = 0.51;
        ctx.market.no_bid = 0.49;
        ctx.market.no_ask = 0.51;
        let old = maker.decide(&ctx).unwrap().remove(0);
        assert_eq!((old.outcome, old.limit_price), (Outcome::No, Some(0.48)));
        maker.register_order("old-no", &old).unwrap();
        ctx.pricing = common::context(0.44, raw).pricing;
        let quotes = maker.decide(&ctx).unwrap();
        assert_eq!(maker.retiring_orders().count(), 1);
        assert_eq!(quotes.len(), 1);
        assert_eq!(
            (quotes[0].outcome, quotes[0].limit_price),
            (Outcome::No, Some(expected))
        );
    }
}

#[test]
fn deep_bid_reprices_normally_as_soon_as_it_becomes_best() {
    let mut maker = maker_with_deep_bid();
    maker
        .on_order_update(&common::update(OrderEventStatus::Accepted, "yes", 100))
        .unwrap();
    let mut ctx = common::context(0.505, 0.505);
    ctx.market.yes_bid = 0.41;
    ctx.market.yes_ask = 0.42;
    ctx.market.no_bid = 0.58;
    ctx.market.no_ask = 0.59;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert!(maker.cancel_orders().is_empty());

    ctx.pricing = common::context(0.51, 0.51).pricing;
    ctx.market.yes_bid = 0.40;
    ctx.market.no_ask = 0.60;
    let improved = maker.decide(&ctx).unwrap();
    assert_eq!(maker.cancel_orders(), ["yes"]);
    assert_eq!(improved.len(), 1);
    assert_eq!(improved[0].limit_price, Some(0.41));
}

#[test]
fn either_edge_outside_the_band_retires_the_order_even_before_ack() {
    for (fair, raw) in [
        (0.499999, 0.51),
        (0.51, 0.499999),
        (0.520001, 0.51),
        (0.51, 0.520001),
    ] {
        let mut maker = maker_with_deep_bid();
        maker.decide(&deep_context(fair, raw)).unwrap();
        assert_eq!(maker.retiring_orders().count(), 1, "{fair} / {raw}");
        assert!(maker.cancel_orders().is_empty());
        // 回到区间内也不能恢复已进入撤单流程的订单。
        maker.decide(&deep_context(0.50, 0.50)).unwrap();
        maker
            .on_order_update(&common::update(OrderEventStatus::Accepted, "yes", 100))
            .unwrap();
        assert_eq!(maker.cancel_orders(), ["yes"]);
    }
}

#[test]
fn partially_filled_no_bid_uses_absolute_edge_width_and_still_obeys_net_cap() {
    let mut maker = SymmetricMakerV1Strategy::new(two_sided_config()).unwrap();
    let mut ctx = common::context(0.50, 0.50);
    ctx.market.tick_size = Some(0.001);
    ctx.market.yes_bid = 0.44;
    ctx.market.yes_ask = 0.536;
    ctx.market.no_bid = 0.464;
    ctx.market.no_ask = 0.56;
    let no = maker
        .decide(&ctx)
        .unwrap()
        .into_iter()
        .find(|q| q.outcome == Outcome::No)
        .unwrap();
    assert_eq!(no.limit_price, Some(0.46));
    maker.register_order("no", &no).unwrap();
    let mut fill = common::update(OrderEventStatus::PartiallyFilled, "no", 100);
    fill.instrument_id = no.instrument_id;
    fill.filled_quantity = 2.;
    maker.on_order_update(&fill).unwrap();

    // NO 的 Edge 为 0.06，原始 Edge 为 0.04，原始价格不支持买一。
    ctx.pricing = common::context(0.48, 0.50).pricing;
    ctx.execution.no_position_qty = 27.;
    let intents = maker.decide(&ctx).unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].outcome, Outcome::Yes);
    assert!(maker.cancel_orders().is_empty());
    ctx.execution.no_position_qty = 28.;
    maker.decide(&ctx).unwrap();
    assert_eq!(maker.cancel_orders(), ["no"]);
}

#[test]
fn deep_edge_band_cannot_override_trading_or_book_guards() {
    let mut paused = deep_context(0.51, 0.51);
    let mut expired = paused.clone();
    let mut crossed = paused.clone();
    paused.execution.opening_allowed = false;
    expired.market.timestamp_ns = expired.market.expiry_ns;
    crossed.market.yes_ask = crossed.market.yes_bid;
    for ctx in [paused, expired, crossed] {
        let mut maker = maker_with_deep_bid();
        assert!(maker.decide(&ctx).unwrap().is_empty());
        assert_eq!(maker.retiring_orders().count(), 1);
    }
}

#[test]
fn only_new_fills_and_normal_terminals_trigger_repricing() {
    use OrderEventStatus::*;
    let mut maker = SymmetricMakerV1Strategy::new(Default::default()).unwrap();
    let ctx = common::context(0.60, 0.60);
    let quote = maker.decide(&ctx).unwrap().remove(0);
    for status in [Canceled, Expired, Filled, Rejected, Denied] {
        maker.register_order("yes", &quote).unwrap();
        let mut update = common::update(Accepted, "yes", 100);
        assert!(!maker.apply_order_update(&update).unwrap());
        if !matches!(status, Rejected | Denied) {
            update.status = PartiallyFilled;
            update.filled_quantity = 2.;
            assert!(maker.apply_order_update(&update).unwrap());
            assert!(!maker.apply_order_update(&update).unwrap());
            assert!(maker.decide(&ctx).unwrap().is_empty());
            if status == Filled {
                update.filled_quantity = quote.quantity;
            }
        }
        update.status = status;
        assert_eq!(
            maker.apply_order_update(&update).unwrap(),
            !matches!(status, Rejected | Denied)
        );
        assert!(!maker.apply_order_update(&update).unwrap());
        assert_eq!(maker.decide(&ctx).unwrap(), [quote.clone()]);
    }
}

#[test]
fn fifth_level_opens_sixth_only_keeps_and_seventh_retires() {
    for tick in [0.01, 0.001] {
        let mut maker = SymmetricMakerV1Strategy::new(Default::default()).unwrap();
        let mut ctx = common::context(0.46, 0.46);
        ctx.market.tick_size = Some(tick);
        ctx.market.yes_ask = 0.80;
        ctx.market.no_bid = 0.20;
        ctx.market.yes_bid = 0.40 + 4. * tick;
        ctx.market.no_ask = 1. - ctx.market.yes_bid;
        let quote = maker
            .decide(&ctx)
            .unwrap()
            .into_iter()
            .find(|q| q.outcome == Outcome::Yes)
            .unwrap();
        assert_eq!(quote.limit_price, Some(0.40));
        maker.register_order("yes", &quote).unwrap();
        maker
            .on_order_update(&common::update(OrderEventStatus::Accepted, "yes", 100))
            .unwrap();

        ctx.market.yes_bid = 0.40 + 5. * tick;
        ctx.market.no_ask = 1. - ctx.market.yes_bid;
        let mut fresh = SymmetricMakerV1Strategy::new(Default::default()).unwrap();
        assert!(
            fresh
                .decide(&ctx)
                .unwrap()
                .iter()
                .all(|q| q.outcome != Outcome::Yes)
        );
        maker.decide(&ctx).unwrap();
        assert!(maker.cancel_orders().is_empty());
        ctx.market.yes_bid = 0.40 + 6. * tick;
        ctx.market.no_ask = 1. - ctx.market.yes_bid;
        maker.decide(&ctx).unwrap();
        assert_eq!(maker.cancel_orders(), ["yes"]);
    }
}

#[test]
fn wide_spread_allows_one_tick_improvement_without_crossing_the_ask() {
    let mut maker = SymmetricMakerV1Strategy::new(Default::default()).unwrap();
    let mut ctx = common::context(0.978, 0.978);
    ctx.market.yes_bid = 0.55;
    ctx.market.no_ask = 0.45;
    for (ask, expected) in [(0.94, 0.56), (0.56, 0.55)] {
        ctx.market.yes_ask = ask;
        ctx.market.no_bid = 1. - ask;
        let quotes = maker.decide(&ctx).unwrap();
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].limit_price, Some(expected));
        assert!(quotes[0].post_only);
    }
}

#[test]
fn minimum_buy_value_filters_only_the_undersized_side_without_sizing_up() {
    let mut maker = SymmetricMakerV1Strategy::new(two_sided_config()).unwrap();
    let context = |fair, bid: f64| {
        let mut ctx = common::context(fair, fair);
        ctx.market.yes_bid = bid;
        ctx.market.yes_ask = bid + 0.01;
        ctx.market.no_bid = 1. - ctx.market.yes_ask;
        ctx.market.no_ask = 1. - bid;
        ctx
    };
    for (fair, bid, allowed) in [(0.23, 0.23, Outcome::No), (0.77, 0.76, Outcome::Yes)] {
        let orders = maker.decide(&context(fair, bid)).unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].outcome, allowed);
        assert_eq!(orders[0].quantity, 5.0);
    }
    let orders = maker.decide(&context(0.24, 0.23)).unwrap();
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0].limit_price, Some(0.20));
    assert_eq!(orders[0].quantity, 5.0);
}

#[test]
fn reduced_cap_retires_only_the_excess_side_at_an_unchanged_price() {
    let mut maker = SymmetricMakerV1Strategy::new(two_sided_config()).unwrap();
    let mut ctx = common::context(0.5, 0.5);
    for order in maker.decide(&ctx).unwrap() {
        let id = if order.outcome == Outcome::Yes {
            "yes"
        } else {
            "no"
        };
        maker.register_order(id, &order).unwrap();
        let mut ack = common::update(OrderEventStatus::Accepted, id, 100);
        ack.instrument_id = order.instrument_id;
        maker.on_order_update(&ack).unwrap();
    }
    for (yes, no, pending_yes, cancel) in [
        (15., 0., 5., vec![]),
        (16., 0., 5., vec!["yes"]),
        (0., 16., 5., vec!["no"]),
        (15., 0., 6., vec!["yes"]),
    ] {
        let mut changed = SymmetricMakerV1Strategy::new(SymmetricMakerV1Config {
            net_cap: 20.,
            ..two_sided_config()
        })
        .unwrap();
        changed.restore_state(maker.snapshot_state()).unwrap();
        ctx.execution.yes_position_qty = yes;
        ctx.execution.no_position_qty = no;
        ctx.execution.pending_yes_qty = pending_yes;
        ctx.execution.pending_no_qty = 5.;
        assert!(changed.decide(&ctx).unwrap().is_empty());
        assert_eq!(changed.cancel_orders(), cancel);
    }
}

#[test]
fn smaller_order_size_preserves_original_fills_and_reserves_until_terminal() {
    let mut ctx = common::context(0.5, 0.5);
    let mut maker = SymmetricMakerV1Strategy::new(two_sided_config()).unwrap();
    let order = maker.decide(&ctx).unwrap().remove(0);
    let mut changed = SelectedStrategy::Maker(
        SymmetricMakerV1Strategy::new(SymmetricMakerV1Config {
            order_quantity: 4.,
            net_cap: 8.,
            ..two_sided_config()
        })
        .unwrap(),
    );
    assert!(changed.register_order("old", &order).is_err());
    let mut update = common::update(OrderEventStatus::PartiallyFilled, "old", 100);
    update.filled_quantity = 5.1;
    assert!(changed.replay_order(&order, &update).is_err());
    update.filled_quantity = 0.5;
    changed.replay_order(&order, &update).unwrap();
    let StrategyState::Maker(state) = changed.snapshot_state() else {
        unreachable!()
    };
    let old = state.maker_markets["market"][0].as_ref().unwrap();
    assert_eq!((old.quantity, old.filled), (5., 0.5));
    ctx.execution.yes_position_qty = 0.5;
    assert!(
        changed
            .decide(&ctx)
            .unwrap()
            .iter()
            .all(|o| o.outcome != Outcome::Yes)
    );
    assert_eq!(changed.cancel_orders(), ["old"]);
    let mut improved = common::context(0.51, 0.51);
    improved.execution = ctx.execution;
    assert!(
        changed
            .decide(&improved)
            .unwrap()
            .iter()
            .all(|o| o.outcome != Outcome::Yes)
    );
    update.status = OrderEventStatus::Canceled;
    changed.on_order_update(&update).unwrap();
    assert!(
        changed
            .decide(&improved)
            .unwrap()
            .iter()
            .any(|o| o.outcome == Outcome::Yes && o.quantity == 4.)
    );
}
