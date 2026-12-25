mod common;
use common::{context, update};
use pm_contracts::{
    BidDepth, DecisionContext, ManagedStrategy, OrderEventStatus::*, Outcome, Strategy, TradeIntent,
};
use pm_strategies::{
    TailV3Config, TailV3Strategy,
    tail_v3::{ExecutionMode, ExecutionMode::*, Phase},
};

fn signal(up: f64, bid: f64, ask: f64) -> DecisionContext {
    let mut ctx = context(up, 0.5);
    let m = &mut ctx.market;
    m.spot = if up > 0.5 { 100_050. } else { 99_950. };
    m.min_order_quantity = Some(0.01);
    m.yes_bid = bid;
    m.yes_ask = ask;
    m.no_bid = if ask == 0. { 0. } else { 1. - ask };
    m.no_ask = if bid == 0. { 0. } else { 1. - bid };
    ctx
}

fn strategy(mode: ExecutionMode, p: f64) -> TailV3Strategy {
    TailV3Strategy::new(TailV3Config {
        probability_threshold: p,
        execution_mode: mode,
        ..Default::default()
    })
    .unwrap()
}
fn ack(s: &mut TailV3Strategy, id: &str, n: f64) {
    let mut u = update(if n > 0. { PartiallyFilled } else { Accepted }, id, 20);
    u.filled_quantity = n;
    s.on_order_update(&u).unwrap();
}
fn prices(o: &[TradeIntent]) -> Vec<(f64, f64)> {
    o.iter()
        .map(|i| (i.limit_price.unwrap(), i.quantity))
        .collect()
}

#[test]
fn high_gate_is_strict_for_new_orders_and_tolerant_only_for_working_makers() {
    for threshold in [0.90, 0.995] {
        let mut s = strategy(Maker, threshold);
        let mut c = signal(0.998, 0.98, 0.);
        let orders = s.decide(&c).unwrap();
        assert_eq!(prices(&orders), [(0.99, 5.)]);
        s.register_order("m", &orders[0]).unwrap();
        assert!(s.can_dispatch(&c, "m"));
        ack(&mut s, "m", 0.);
        c.execution.pending_yes_qty = 5.;
        for p in [0.991, 0.990] {
            c.pricing.up_probability = p;
            assert!(s.decide(&c).unwrap().is_empty());
            assert!(s.has_resting_maker("market"));
            assert!(!s.can_dispatch(&c, "m"));
        }
        c.pricing.up_probability = 0.9899;
        s.decide(&c).unwrap();
        assert_eq!(s.retiring_orders().count(), 1);
        assert_eq!(s.take_withdrawal().unwrap().reason, "fair_below_threshold");
        c.pricing.up_probability = 0.998;
        assert!(s.decide(&c).unwrap().is_empty());
        s.on_order_update(&update(Canceled, "m", 30)).unwrap();
        c.execution.pending_yes_qty = 0.;
        assert_eq!(s.decide(&c).unwrap().len(), 1);
    }
    let mut high = strategy(Mixed, 0.995);
    assert!(
        high.decide(&signal(0.99499, 0.96, 0.98))
            .unwrap()
            .is_empty()
    );
    let mut c = signal(0.995, 0.96, 0.98);
    c.market.spot = 100049.99;
    assert!(high.decide(&c).unwrap().is_empty());
}

#[test]
fn cancel_depends_on_own_price_and_distance_even_below_the_entry_floor() {
    let mut s = strategy(Maker, 0.90);
    let o = s.decide(&signal(0.90, 0.79, 0.85)).unwrap().remove(0);
    assert_eq!(o.limit_price, Some(0.80));
    s.register_order("m", &o).unwrap();
    ack(&mut s, "m", 0.);
    for p in [0.93, 0.895] {
        assert!(s.decide(&signal(p, 0.79, 0.85)).unwrap().is_empty());
        assert!(s.has_resting_maker("market"));
    }
    let mut c = signal(0.95, 0.79, 0.85);
    c.market.spot = 100049.;
    s.decide(&c).unwrap();
    assert_eq!(s.take_withdrawal().unwrap().reason, "tail_distance");
}

#[test]
fn price_improvement_falls_back_to_bid_and_never_chases_itself() {
    let mut s = strategy(Maker, 0.90);
    let mut c = signal(0.95, 0.90, 0.95);
    let o = s.decide(&c).unwrap().remove(0);
    assert_eq!(o.limit_price, Some(0.90));
    s.register_order("m", &o).unwrap();
    ack(&mut s, "m", 0.);
    c.market.yes_bid_depth = Some(BidDepth {
        quantity: 5.,
        next_price: Some(0.89),
    });
    assert!(s.decide(&c).unwrap().is_empty());
    assert!(s.has_resting_maker("market"));
    c.market.yes_bid_depth.as_mut().unwrap().next_price = Some(0.87);
    s.decide(&c).unwrap();
    assert_eq!(s.take_withdrawal().unwrap().reason, "book_moved");
    s.on_order_update(&update(Canceled, "m", 30)).unwrap();
    assert!(s.decide(&c).unwrap().is_empty());
    c.market.yes_bid = 0.87;
    c.market.book_timestamp_ns = 31;
    assert_eq!(prices(&s.decide(&c).unwrap()), [(0.88, 5.)]);
    let mut c = signal(0.995, 0.95, 0.97);
    c.execution.yes_position_qty = 12.5;
    assert_eq!(prices(&s.decide(&c).unwrap()), [(0.95, 2.5)]);
}

#[test]
fn separate_inflight_limits_partial_fills_and_shared_cash() {
    let mut s = strategy(Mixed, 0.90);
    let mut c = signal(0.995, 0.93, 0.95);
    let orders = s.decide(&c).unwrap();
    assert_eq!(
        prices(&orders),
        [(0.99, 5.), (0.97, 5.), (0.95, 5.), (0.94, 15.)]
    );
    for (id, t) in ["a", "b", "c", "m"].into_iter().zip(&orders) {
        s.register_order(id, t).unwrap();
    }
    c.execution.pending_yes_qty = 30.;
    assert!(s.decide(&c).unwrap().is_empty());
    assert!(s.can_dispatch(&c, "c"));
    ack(&mut s, "m", 4.);
    c.execution.pending_yes_qty = 26.;
    c.execution.yes_position_qty = 4.;
    assert!(!s.can_dispatch(&c, "c"));
    assert!(s.decide(&c).unwrap().is_empty());
    assert!(s.has_resting_maker("market"));
    c.execution.yes_position_qty = 17.;
    c.execution.pending_yes_qty = 11.;
    assert!(s.decide(&c).unwrap().is_empty());
    assert_eq!(s.retiring_orders().count(), 1);
    let mut c = signal(0.995, 0.93, 0.95);
    c.execution.free_collateral = 9.;
    let orders = strategy(Mixed, 0.90).decide(&c).unwrap();
    assert!(
        orders
            .iter()
            .map(|t| t.quantity * t.limit_price.unwrap())
            .sum::<f64>()
            <= 9. + 1e-9
    );
}

#[test]
fn holding_tolerance_can_only_keep_existing_quantity() {
    let mut s = strategy(Maker, 0.90);
    let o = s.decide(&signal(0.995, 0.93, 0.95)).unwrap().remove(0);
    s.register_order("m", &o).unwrap();
    ack(&mut s, "m", 0.);
    s.decide(&signal(0.994, 0.93, 0.95)).unwrap();
    assert!(s.has_resting_maker("market"));
    s.decide(&signal(0.99, 0.93, 0.95)).unwrap();
    assert_eq!(s.retiring_orders().count(), 1);
}

#[test]
fn wait_for_original_terminal_then_hedge_only_and_never_reopen() {
    for mode in [Maker, Taker, Mixed] {
        let mut s = strategy(mode, 0.90);
        let start = signal(0.995, 0.93, 0.95);
        let mut orders = s.decide(&start).unwrap();
        let first = orders.pop().unwrap();
        s.register_order("a", &first).unwrap();
        ack(&mut s, "a", 3.);
        let mut opposite = signal(0.004, 0.05, 0.07);
        opposite.execution.yes_position_qty = 3.;
        opposite.execution.pending_yes_qty = first.quantity - 3.;
        assert!(s.decide(&opposite).unwrap().is_empty());
        assert_eq!(s.direction("market"), Some((Outcome::Yes, Phase::Draining)));
        let mut done = update(Canceled, "a", 50);
        done.filled_quantity = 3.;
        s.on_order_update(&done).unwrap();
        opposite.execution.pending_yes_qty = 0.;
        let hedge = s.decide(&opposite).unwrap();
        assert_eq!(hedge.len(), 1);
        assert_eq!(hedge[0].outcome, Outcome::No);
        assert_eq!(hedge[0].post_only, mode == Maker);
        assert_eq!(hedge[0].quantity, 3.);
        s.register_order("b", &hedge[0]).unwrap();
        let mut fill = update(Filled, "b", 60);
        fill.filled_quantity = 3.;
        fill.instrument_id = hedge[0].instrument_id.clone();
        s.on_order_update(&fill).unwrap();
        let mut restored = strategy(mode, 0.9);
        restored
            .restore_state(
                serde_json::from_slice(&serde_json::to_vec(&s.snapshot_state()).unwrap()).unwrap(),
            )
            .unwrap();
        opposite.execution.no_position_qty = 3.;
        assert!(restored.decide(&opposite).unwrap().is_empty());
        assert!(restored.decide(&start).unwrap().is_empty());
    }
}

#[test]
fn after_cancel_only_demonstrably_external_depth_can_be_reused() {
    let mut s = strategy(Maker, 0.90);
    let mut c = signal(0.995, 0.98, 0.99);
    let first = s.decide(&c).unwrap().remove(0);
    assert_eq!(first.quantity, 7.5);
    s.register_order("m", &first).unwrap();
    ack(&mut s, "m", 0.);
    c.execution.yes_position_qty = 5.;
    s.decide(&c).unwrap();
    assert_eq!(s.take_withdrawal().unwrap().reason, "target_reached");
    s.on_order_update(&update(Canceled, "m", 30)).unwrap();
    assert!(s.decide(&c).unwrap().is_empty());
    c.market.yes_bid_depth = Some(BidDepth {
        quantity: 7.5,
        next_price: Some(0.97),
    });
    assert!(s.decide(&c).unwrap().is_empty());
    c.market.yes_bid_depth.as_mut().unwrap().quantity = 278.66;
    assert_eq!(prices(&s.decide(&c).unwrap()), [(0.98, 2.5)]);
}

#[test]
fn accumulated_fill_roundoff_does_not_lose_a_step() {
    let mut s = strategy(Maker, 0.90);
    let mut c = signal(0.95, 0.89, 0.90);
    c.execution.yes_position_qty = 2.00000000000003;
    assert_eq!(prices(&s.decide(&c).unwrap()), [(0.89, 3.)]);
    c.execution.yes_position_qty = 2.00001;
    assert_eq!(prices(&s.decide(&c).unwrap()), [(0.89, 2.99)]);
}

#[test]
fn rejected_maker_does_not_block_taker_at_the_same_price() {
    let mut s = strategy(Mixed, 0.90);
    let mut c = signal(0.995, 0.94, 0.96);
    c.execution.yes_position_qty = 10.;
    let maker = s
        .decide(&c)
        .unwrap()
        .into_iter()
        .find(|o| o.post_only)
        .unwrap();
    assert_eq!(prices(std::slice::from_ref(&maker)), [(0.95, 5.)]);
    s.suppress_rejected_quote(&maker, false);
    c.market.yes_ask = 0.95;
    assert!(
        s.decide(&c)
            .unwrap()
            .iter()
            .any(|o| !o.post_only && o.limit_price == Some(0.95) && o.quantity == 5.)
    );
}
