mod common;

use pm_contracts::{ManagedStrategy, OrderEventStatus, Outcome, Strategy};
use pm_strategies::{
    SelectedStrategy, StrategyState, SymmetricMakerV1Config, SymmetricMakerV1Strategy,
};

#[test]
fn minimum_buy_value_filters_only_the_undersized_side_without_sizing_up() {
    let mut maker = SymmetricMakerV1Strategy::new(Default::default()).unwrap();
    for (fair, allowed) in [(0.30, Outcome::No), (0.70, Outcome::Yes)] {
        let orders = maker.decide(&common::context(fair, fair)).unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].outcome, allowed);
        assert_eq!(orders[0].quantity, 5.0);
    }
    let orders = maker.decide(&common::context(0.35, 0.35)).unwrap();
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0].limit_price, Some(0.20));
    assert_eq!(orders[0].quantity, 5.0);
}

#[test]
fn reduced_cap_retires_only_the_excess_side_at_an_unchanged_price() {
    let mut maker = SymmetricMakerV1Strategy::new(Default::default()).unwrap();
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
            ..Default::default()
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
    let mut maker = SymmetricMakerV1Strategy::new(Default::default()).unwrap();
    let order = maker.decide(&ctx).unwrap().remove(0);
    let mut changed = SelectedStrategy::Maker(
        SymmetricMakerV1Strategy::new(SymmetricMakerV1Config {
            order_quantity: 4.,
            net_cap: 8.,
            ..Default::default()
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
