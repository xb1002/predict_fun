mod common;

use pm_contracts::{ManagedStrategy, OrderEventStatus, Outcome, Strategy};
use pm_strategies::{
    SelectedStrategy, StrategyState, SymmetricMakerV1Config, SymmetricMakerV1Strategy,
};

fn two_sided_config() -> SymmetricMakerV1Config {
    SymmetricMakerV1Config {
        start_edge: 0.05,
        ..Default::default()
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
fn midpoint_band_uses_final_price_and_retires_quotes_outside_ten_cents() {
    let mut maker = SymmetricMakerV1Strategy::new(Default::default()).unwrap();
    assert!(maker.decide(&common::context(0.5, 0.5)).unwrap().is_empty());
    let orders = maker.decide(&common::context(0.44, 0.44)).unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].outcome, Outcome::No);

    let mut ctx = common::context(0.55, 0.55);
    ctx.market.yes_ask = 0.51;
    ctx.market.no_bid = 0.49;
    ctx.market.tick_size = Some(0.001);
    let orders = maker.decide(&ctx).unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].outcome, Outcome::Yes);
    assert_eq!(orders[0].limit_price, Some(0.40));
    maker.register_order("yes", &orders[0]).unwrap();
    maker
        .on_order_update(&common::update(OrderEventStatus::Accepted, "yes", 100))
        .unwrap();
    ctx.market.yes_ask = 0.511;
    ctx.market.no_bid = 0.489;
    assert!(maker.decide(&ctx).unwrap().is_empty());
    assert_eq!(maker.cancel_orders(), ["yes"]);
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
    for (fair, bid, allowed) in [(0.24, 0.24, Outcome::No), (0.76, 0.75, Outcome::Yes)] {
        let orders = maker.decide(&context(fair, bid)).unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].outcome, allowed);
        assert_eq!(orders[0].quantity, 5.0);
    }
    let orders = maker.decide(&context(0.25, 0.24)).unwrap();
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
