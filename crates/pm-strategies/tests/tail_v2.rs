mod common;

use common::{context, update};
use pm_contracts::{
    BidDepth, DecisionContext, ExecutionSnapshot, ManagedStrategy, OrderEventStatus::*, OrderKind,
    Outcome, Strategy, TimeInForce, TradeIntent, Validate,
};
use pm_strategies::{TAIL_V2, TailV2Config, TailV2Strategy, tail_v2::ExecutionMode::*};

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

fn strategy(mode: pm_strategies::tail_v2::ExecutionMode) -> TailV2Strategy {
    TailV2Strategy::new(TailV2Config {
        execution_mode: mode,
        ..Default::default()
    })
    .unwrap()
}

fn amounts(orders: &[TradeIntent]) -> Vec<(f64, f64)> {
    orders
        .iter()
        .map(|o| (o.limit_price.unwrap(), o.quantity))
        .collect()
}

#[test]
fn selecting_or_changing_sides_requires_both_confirmations_and_a_usable_book() {
    let mut s = strategy(Taker);
    let mut c = signal(0.99499999, 0.97, 0.98);
    assert!(s.decide(&c).unwrap().is_empty());
    c.pricing.up_probability = 0.995;
    for spot in [100_049.999, 99_900.] {
        c.market.spot = spot;
        assert!(s.decide(&c).unwrap().is_empty());
    }
    assert!(s.decide(&signal(1., 0.99, 0.)).unwrap().is_empty());
    assert_eq!(s.locked_side("market"), None);
    let mut down = signal(0.005, 0.01, 0.);
    down.market.expiry_ns += 200 * common::SECOND;
    let orders = s.decide(&down).unwrap();
    assert_eq!(amounts(&orders), [(0.99, 10.)]);
    assert_eq!(orders[0].outcome, Outcome::No);
    assert_eq!(orders[0].bid, None);
    assert_eq!(orders[0].instrument_id, "no.PREDICT");
    let mut restored = strategy(Mixed);
    let bytes = serde_json::to_vec(&s.snapshot_state()).unwrap();
    restored
        .restore_state(serde_json::from_slice(&bytes).unwrap())
        .unwrap();
    assert_eq!(restored.locked_side("market"), Some(Outcome::No));
    assert!(restored.lock_side("market", Outcome::Yes).is_err());
    let mut up = signal(0.99499999, 0.95, 0.96);
    assert!(restored.decide(&up).unwrap().is_empty());
    up.pricing.up_probability = 0.995;
    up.market.spot = 100_049.999;
    assert!(restored.decide(&up).unwrap().is_empty());
    assert!(restored.decide(&signal(1., 0., 0.)).unwrap().is_empty());
    assert_eq!(restored.locked_side("market"), Some(Outcome::No));
    up.market.spot = 100_050.;
    assert_eq!(restored.decide(&up).unwrap()[0].outcome, Outcome::Yes);
}

#[test]
fn mixed_can_switch_from_no_maker_to_yes_ioc_only_after_cancel_confirmation() {
    let mut s = strategy(Mixed);
    let maker = s.decide(&signal(0.004, 0., 0.01)).unwrap().remove(0);
    assert!(maker.post_only && maker.outcome == Outcome::No);
    s.register_order("a", &maker).unwrap();
    let mut ack = update(Accepted, "a", 1);
    ack.instrument_id = maker.instrument_id;
    s.on_order_update(&ack).unwrap();
    let mut up = signal(0.996, 0.29, 0.30);
    assert!(s.decide(&up).unwrap().is_empty());
    assert_eq!(s.retiring_orders().count(), 1);
    let mut restored = strategy(Mixed);
    restored.restore_state(s.snapshot_state()).unwrap();
    assert!(restored.decide(&up).unwrap().is_empty());
    ack.status = Canceled;
    restored.on_order_update(&ack).unwrap();
    up.execution.pending_no_qty = 0.01;
    assert!(restored.decide(&up).unwrap().is_empty());
    assert_eq!(restored.locked_side("market"), Some(Outcome::No));
    up.execution.pending_no_qty = 0.;
    let orders = restored.decide(&up).unwrap();
    assert_eq!(orders[0].time_in_force, TimeInForce::Ioc);
    assert_eq!(orders[0].outcome, Outcome::Yes);
    restored.register_order("b", &orders[0]).unwrap();
}

#[test]
fn taker_waits_for_the_last_ioc_before_switching() {
    let mut s = strategy(Taker);
    let orders = s.decide(&signal(0.995, 0.97, 0.98)).unwrap();
    s.register_order("a", &orders[0]).unwrap();
    s.register_order("b", &orders[1]).unwrap();
    let down = signal(0.004, 0.02, 0.03);
    s.on_order_update(&update(Accepted, "b", 1)).unwrap();
    s.on_order_update(&update(Canceled, "a", 2)).unwrap();
    assert!(s.decide(&down).unwrap().is_empty());
    assert_eq!(s.locked_side("market"), Some(Outcome::Yes));
    s.on_order_update(&update(Canceled, "b", 3)).unwrap();
    assert_eq!(s.decide(&down).unwrap()[0].outcome, Outcome::No);
}

#[test]
fn maker_requires_zero_gross_positions_and_no_pending_or_rollback_exposure() {
    let mut s = strategy(Maker);
    let order = s.decide(&signal(0.995, 0.99, 0.)).unwrap().remove(0);
    s.register_order("a", &order).unwrap();
    let mut fill = update(PartiallyFilled, "a", 1);
    fill.filled_quantity = 0.01;
    s.on_order_update(&fill).unwrap();
    fill.status = Canceled;
    s.on_order_update(&fill).unwrap();
    let down = signal(0.004, 0., 0.01);
    let risks: &[fn(&mut ExecutionSnapshot)] = &[
        |e| e.yes_position_qty = 0.01,
        |e| e.no_position_qty = 0.01,
        |e| {
            e.yes_position_qty = 0.01;
            e.no_position_qty = 0.01;
        },
        |e| e.pending_yes_qty = 0.01,
        |e| e.pending_no_qty = 0.01,
        |e| e.pending_reduce_yes_qty = 0.01,
        |e| e.pending_reduce_no_qty = 0.01,
        |e| e.pending_close = true,
        |e| e.rollback_yes_qty = 0.01,
        |e| e.rollback_no_qty = 0.01,
        |e| e.opening_allowed = false,
    ];
    for set_risk in risks {
        let mut c = down.clone();
        set_risk(&mut c.execution);
        assert!(s.decide(&c).unwrap().is_empty(), "{:?}", c.execution);
        assert_eq!(s.locked_side("market"), Some(Outcome::Yes));
    }
    assert_eq!(s.decide(&down).unwrap()[0].outcome, Outcome::No);
}

#[test]
fn taker_ladder_uses_incremental_targets_and_does_not_spend_skipped_dust() {
    let mut s = strategy(Taker);
    let mut c = signal(0.995, 0., 0.89);
    let orders = s.decide(&c).unwrap();
    assert_eq!(
        amounts(&orders),
        [
            (0.99, 10.),
            (0.98, 2.22),
            (0.97, 2.22),
            (0.96, 2.22),
            (0.95, 2.22)
        ]
    );
    assert!(orders.iter().all(|o| o.order_kind == OrderKind::Market
        && !o.post_only
        && o.time_in_force == TimeInForce::Ioc
        && o.reason == TAIL_V2));
    c.execution.yes_position_qty = 9.5;
    c.market.yes_ask = 0.97;
    assert_eq!(
        amounts(&s.decide(&c).unwrap()),
        [(0.98, 2.72), (0.97, 2.22)]
    );
    c.execution.free_collateral = 1.47;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.98, 1.5)]);
    c.execution.free_collateral = 0.99;
    assert!(s.decide(&c).unwrap().is_empty());
    c.execution.free_collateral = 100.;
    c.execution.pending_yes_qty = 5.;
    assert!(s.decide(&c).unwrap().is_empty());
}

#[test]
fn small_mixed_orders_skip_dust_and_fund_the_taker_first() {
    let mut s = TailV2Strategy::new(TailV2Config {
        execution_mode: Mixed,
        base_quantity: 5.,
        max_probability_multiplier: 1.,
        max_price_multiplier: 2.,
        ..Default::default()
    })
    .unwrap();
    for p in [0.995, 1.] {
        let mut c = signal(p, 0.89, 0.90);
        c.execution.free_collateral = 20.;
        assert_eq!(
            amounts(&s.decide(&c).unwrap()),
            [
                (0.99, 5.),
                (0.97, 1.11),
                (0.95, 1.11),
                (0.93, 1.11),
                (0.91, 1.11),
                (0.89, 10.)
            ]
        );
        c.execution.free_collateral = 6.;
        assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.99, 5.), (0.97, 1.08)]);
    }
    let mut c = signal(1., 0.99, 0.);
    c.execution.free_collateral = 2.50;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.99, 2.52)]);
    c.execution.free_collateral = 20.;
    let first = s.decide(&c).unwrap().remove(0);
    assert!(first.post_only && first.quantity == 5.);
    s.register_order("old", &first).unwrap();
    c.execution.pending_yes_qty = first.quantity;
    c.market.yes_bid = 0.90;
    assert!(s.decide(&c).unwrap().is_empty());
    assert_eq!(s.retiring_orders().count(), 0);
    s.retire_all();
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.90, 10.)]);
    assert_eq!(s.retiring_orders().count(), 1);
    s.on_order_update(&update(Canceled, "old", 1)).unwrap();
    c.execution.pending_yes_qty = 0.;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.90, 10.)]);
}

#[test]
fn fifth_increment_matches_september_market_2190306() {
    let orders = strategy(Taker)
        .decide(&signal(0.996166901263, 0.94, 0.95))
        .unwrap();
    assert_eq!(
        amounts(&orders),
        [
            (0.99, 12.33),
            (0.98, 2.74),
            (0.97, 2.74),
            (0.96, 2.74),
            (0.95, 2.74)
        ]
    );
}

#[test]
fn mixed_waits_for_the_whole_batch_only_on_the_taker_side() {
    let mut s = strategy(Mixed);
    let mut c = signal(0.995, 0.97, 0.98);
    let orders = s.decide(&c).unwrap();
    assert_eq!(amounts(&orders), [(0.99, 10.), (0.98, 2.22), (0.97, 14.44)]);
    assert!(orders[2].post_only);
    for (id, order) in ["a", "b"].into_iter().zip(&orders) {
        s.register_order(id, order).unwrap();
    }
    c.execution.pending_yes_qty = 12.22;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.97, 14.44)]);
    assert!(s.entry_confirmed);
    c.market.spot = 100_049.;
    assert!(s.decide(&c).unwrap().is_empty());
    assert!(!s.entry_confirmed);
    c.market.spot = 100_050.;
    c.market.yes_ask = 0.;
    let mut fill = update(PartiallyFilled, "a", 1);
    fill.filled_quantity = 4.;
    s.on_order_update(&fill).unwrap();
    s.on_order_update(&update(Accepted, "b", 2)).unwrap();
    c.execution.yes_position_qty = 4.;
    c.execution.pending_yes_qty = 8.22 + 1.;
    let state = serde_json::to_vec(&s.snapshot_state()).unwrap();
    s.restore_state(serde_json::from_slice(&state).unwrap())
        .unwrap();
    // 已成交 4 份及外部 1 份都要扣除，两笔 IOC 未成交余量不占 Maker 目标。
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.97, 9.44)]);
    assert!(s.entry_confirmed);
    fill.status = Filled;
    s.on_order_update(&fill).unwrap();
    c.execution.pending_yes_qty = 2.22;
    c.market.yes_ask = 0.98;
    let next = s.decide(&c).unwrap();
    assert_eq!(amounts(&next), [(0.97, 10.44)]);
    assert!(next[0].post_only && next[0].time_in_force == TimeInForce::Gtc);
    s.register_order("maker", &next[0]).unwrap();
    s.on_order_update(&update(Canceled, "b", 3)).unwrap();
    c.execution.pending_yes_qty = next[0].quantity;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.99, 6.), (0.98, 2.22)]);
}

#[test]
fn maker_keeps_queue_until_fair_or_safety_check_fails() {
    let mut s = strategy(Maker);
    assert!(s.decide(&signal(0.995, 0., 0.99)).unwrap().is_empty());
    let mut c = signal(0.995, 0.99, 0.);
    let order = s.decide(&c).unwrap().remove(0);
    assert!(order.post_only && order.order_kind == OrderKind::Limit);
    s.register_order("a", &order).unwrap();
    s.on_order_update(&update(Accepted, "a", 1)).unwrap();
    c.execution.pending_yes_qty = 10.;
    c.market.spot = 100_000.;
    c.pricing.up_probability = 0.99;
    assert!(s.decide(&c).unwrap().is_empty());
    assert!(!s.entry_confirmed);
    assert_eq!(s.retiring_orders().count(), 0);
    for i in 0..5 {
        let mut changed = c.clone();
        let mut copy = strategy(Maker);
        copy.restore_state(s.snapshot_state()).unwrap();
        match i {
            0 => changed.pricing.up_probability = 0.989999,
            1 => changed.market.spot_age_ns = 1_000_000_001,
            2 => changed.execution.timestamp_ns += 1_000_000_001,
            3 => changed.market.expiry_ns = c.market.timestamp_ns,
            _ => changed.market.yes_bid = 0.,
        }
        assert!(copy.decide(&changed).unwrap().is_empty());
        assert_eq!(copy.retiring_orders().count(), 1);
    }
}

#[test]
fn only_fresh_inputs_can_open_or_reselect_in_any_mode() {
    for mode in [Taker, Maker, Mixed] {
        for (price_age, book_age, spot_age, fresh) in [
            (499_999_999, 500_000_000, 1_000_000_000, true),
            (500_000_000, 0, 0, false),
            (0, 500_000_001, 0, false),
            (0, 0, 1_000_000_001, false),
        ] {
            let mut s = strategy(mode);
            s.lock_side("market", Outcome::No).unwrap();
            let mut c = signal(0.995, 0.97, 0.98);
            c.pricing.timestamp_ns -= price_age;
            c.market.book_age_ns = book_age;
            c.market.spot_age_ns = spot_age;
            assert_eq!(!s.decide(&c).unwrap().is_empty(), fresh);
            assert_eq!(s.entry_confirmed, fresh);
            assert_eq!(
                s.locked_side("market"),
                Some(if fresh { Outcome::Yes } else { Outcome::No })
            );
        }
    }
}

#[test]
fn runtime_limits_can_tighten_but_not_extend_tail_deadlines() {
    let mut s = strategy(Mixed);
    let mut c = signal(0.995, 0.99, 0.);
    let t = c.market.timestamp_ns;
    c.market.book_age_ns = 310_000_000;
    c.market.spot_age_ns = 790_000_000;
    s.set_input_limits(300_000_000, 800_000_000);
    assert_eq!(
        s.quote_deadlines_ns(&c.market, t),
        (t - 9_999_999, t + 10_000_001)
    );
    assert!(s.decide(&c).unwrap().is_empty());
    s.set_input_limits(5 * common::SECOND, 5 * common::SECOND);
    assert_eq!(s.snapshot_limits_ns("market"), (500_000_000, 1_000_000_000));
    assert_eq!(
        s.quote_deadlines_ns(&c.market, t),
        (t + 190_000_001, t + 1_210_000_001)
    );
    assert_eq!(s.decide(&c).unwrap().len(), 1);
}

#[test]
fn resting_grace_never_allows_an_ioc_or_replacement() {
    let mut s = strategy(Mixed);
    let mut c = signal(0.995, 0.97, 0.);
    let order = s.decide(&c).unwrap().remove(0);
    s.register_order("a", &order).unwrap();
    s.on_order_update(&update(Accepted, "a", 1)).unwrap();
    c.execution.pending_yes_qty = order.quantity;
    c.pricing.up_probability = 1.;
    c.market.yes_ask = 0.98;
    c.market.no_bid = 0.02;
    for (elapsed, book_age, spot_age, keep) in [
        (500_000_000, 0, 0, true),
        (1_000_000_000, 0, 0, true),
        (1_000_000_001, 0, 0, false),
        (0, 500_000_001, 0, true),
        (0, 1_000_000_000, 0, true),
        (0, 10_000_000_001, 0, true),
        (50_000_000, 950_000_000, 950_000_000, true),
        (50_000_001, 950_000_000, 0, true),
        (50_000_001, 0, 950_000_000, false),
    ] {
        let mut copy = strategy(Mixed);
        copy.restore_state(s.snapshot_state()).unwrap();
        let mut changed = c.clone();
        changed.execution.timestamp_ns += elapsed;
        changed.market.book_age_ns = book_age;
        changed.market.spot_age_ns = spot_age;
        assert!(copy.decide(&changed).unwrap().is_empty());
        assert!(!copy.entry_confirmed);
        assert_eq!(
            copy.snapshot_limits_ns("market").0,
            if keep { i64::MAX } else { 500_000_000 }
        );
        assert_eq!(copy.retiring_orders().count(), usize::from(!keep));
    }
    s.recheck_resting(&c).unwrap();
    assert!(!s.entry_confirmed);
    assert_eq!(s.retiring_orders().count(), 0);
    assert!(!s.decide(&c).unwrap().is_empty());
    c.market.book_age_ns = 600_000_000;
    c.market.yes_bid = 0.96;
    assert!(s.decide(&c).unwrap().is_empty());
    assert_eq!(s.retiring_orders().count(), 0);
}

#[test]
fn model_recheck_can_retire_but_never_open_or_select_a_direction() {
    let mut s = strategy(Mixed);
    let mut c = signal(0.995, 0.99, 0.);
    s.recheck_resting(&c).unwrap();
    assert_eq!(s.locked_side("market"), None);
    let order = s.decide(&c).unwrap().remove(0);
    s.register_order("a", &order).unwrap();
    s.on_order_update(&update(Accepted, "a", 1)).unwrap();
    c.execution.pending_yes_qty = order.quantity;
    for (p, keep) in [(0.99, true), (0.989, false), (1., false)] {
        c.pricing.up_probability = p;
        c.pricing.down_probability = 1. - p;
        s.recheck_resting(&c).unwrap();
        assert!(!s.entry_confirmed);
        assert_eq!(s.has_resting_maker("market"), keep);
        assert_eq!(s.retiring_orders().count(), usize::from(!keep));
        let detail = s.take_withdrawal();
        if p == 0.989 {
            let detail = detail.unwrap();
            assert_eq!(detail.client_order_id, "a");
            assert_eq!(detail.reason, "fair_below_threshold");
            assert_eq!(detail.fair, Some(p));
        } else {
            assert!(detail.is_none());
        }
    }
}

#[test]
fn replacement_counts_external_orders_rollback_and_late_fills() {
    let mut s = strategy(Maker);
    let mut c = signal(0.995, 0.99, 0.);
    let first = s.decide(&c).unwrap().remove(0);
    s.register_order("a", &first).unwrap();
    c.market.yes_bid = 0.98;
    s.retire_all();
    c.execution.pending_yes_qty = 10.;
    let second = s.decide(&c).unwrap().remove(0);
    assert_eq!(second.quantity, 12.22);
    s.register_order("b", &second).unwrap();
    assert_eq!(s.retiring_orders().count(), 1);
    c.execution.yes_position_qty = 1.;
    c.execution.pending_yes_qty = 21.22;
    let mut late = update(PartiallyFilled, "a", 2);
    late.filled_quantity = 1.;
    s.on_order_update(&late).unwrap();
    s.recheck_limits(&c.execution);
    assert_eq!(s.retiring_orders().count(), 2);

    let mut s = strategy(Maker);
    let mut c = signal(1., 0.99, 0.);
    let order = s.decide(&c).unwrap().remove(0);
    assert_eq!(order.quantity, 20.);
    s.register_order("old", &order).unwrap();
    c.market.yes_bid = 0.89;
    s.retire_all();
    c.execution.pending_yes_qty = 25.;
    c.execution.yes_position_qty = 2.;
    c.execution.rollback_yes_qty = 1.;
    c.execution.no_position_qty = 100.;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.89, 52.)]);
}

#[test]
fn canceled_maker_late_fill_rechecks_the_replacement_below_the_hard_cap() {
    let mut s = strategy(Maker);
    let mut c = signal(0.995, 0.99, 0.);
    let old = s.decide(&c).unwrap().remove(0);
    s.register_order("old", &old).unwrap();
    s.retire_all();
    s.on_order_update(&update(Canceled, "old", 1)).unwrap();
    let new = s.decide(&c).unwrap().remove(0);
    s.register_order("new", &new).unwrap();
    c.execution.pending_yes_qty = new.quantity;
    c.execution.yes_position_qty = 1.;
    let mut late = update(Canceled, "old", 2);
    late.filled_quantity = 1.;
    let state = serde_json::to_vec(&s.snapshot_state()).unwrap();
    s.restore_state(serde_json::from_slice(&state).unwrap())
        .unwrap();
    assert!(s.apply_order_update(&late).unwrap());
    s.recheck_limits(&c.execution);
    assert_eq!(s.retiring_orders().next().unwrap().client_order_id, "new");
    assert!(!s.apply_order_update(&late).unwrap());
}

#[test]
fn canceled_maker_replays_do_not_retire_a_correctly_sized_quote() {
    let mut s = TailV2Strategy::new(TailV2Config {
        execution_mode: Maker,
        base_quantity: 5.,
        max_probability_multiplier: 1.,
        max_price_multiplier: 2.,
        ..Default::default()
    })
    .unwrap();
    let mut c = signal(0.995, 0.99, 0.);
    let order = s.decide(&c).unwrap().remove(0);
    s.register_order("a", &order).unwrap();
    let mut partial = update(PartiallyFilled, "a", 1);
    partial.filled_quantity = 1.;
    s.on_order_update(&partial).unwrap();
    s.retire_all();
    partial.status = Canceled;
    s.on_order_update(&partial).unwrap();
    c.execution.yes_position_qty = 1.;
    let next = s.decide(&c).unwrap().remove(0);
    assert_eq!(next.quantity, 4.);
    s.register_order("b", &next).unwrap();
    c.execution.pending_yes_qty = next.quantity;
    assert!(!s.apply_order_update(&partial).unwrap());
    s.recheck_limits(&c.execution);
    assert_eq!(s.retiring_orders().count(), 0);
    partial.filled_quantity = 1.2;
    c.execution.yes_position_qty = 1.2;
    assert!(s.apply_order_update(&partial).unwrap());
    s.recheck_limits(&c.execution);
    assert_eq!(s.retiring_orders().count(), 1);
    assert_eq!(
        s.take_withdrawal().unwrap().reason,
        "position_or_account_risk"
    );
}

#[test]
fn fill_after_a_flat_direction_switch_blocks_the_opposite_quote() {
    let mut s = strategy(Maker);
    let old = s.decide(&signal(0.995, 0.99, 0.)).unwrap().remove(0);
    s.register_order("yes", &old).unwrap();
    s.retire_all();
    s.on_order_update(&update(Canceled, "yes", 1)).unwrap();
    let mut down = signal(0.004, 0., 0.01);
    let replacement = s.decide(&down).unwrap().remove(0);
    assert_eq!(replacement.outcome, Outcome::No);
    s.register_order("no", &replacement).unwrap();
    down.execution.pending_no_qty = replacement.quantity;
    down.execution.yes_position_qty = 1.;
    let mut late = update(Canceled, "yes", 2);
    late.filled_quantity = 1.;
    s.on_order_update(&late).unwrap();
    s.recheck_limits(&down.execution);
    assert_eq!(s.retiring_orders().count(), 1);
    assert!(!s.within_cap(&down.execution));
    s.on_order_update(&update(Canceled, "no", 3)).unwrap();
    down.execution.pending_no_qty = 0.;
    assert!(s.decide(&down).unwrap().is_empty());
    down.execution.yes_position_qty = 0.;
    assert_eq!(s.decide(&down).unwrap()[0].outcome, Outcome::No);
}

#[test]
fn maker_and_ioc_ignore_unfilled_shares_and_retire_at_the_filled_target() {
    let mut s = strategy(Mixed);
    let mut c = signal(0.995, 0.98, 0.);
    let maker = s.decide(&c).unwrap().remove(0);
    s.register_order("maker", &maker).unwrap();
    c.execution.pending_yes_qty = maker.quantity;
    c.market.yes_ask = 0.99;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.99, 10.)]);
    c.pricing.up_probability = 1.;
    let ioc = s.decide(&c).unwrap().remove(0);
    assert_eq!(ioc.quantity, 20.);
    assert_eq!(s.retiring_orders().count(), 0);
    s.register_order("ioc", &ioc).unwrap();
    let mut fill = update(Filled, "ioc", 1);
    fill.filled_quantity = ioc.quantity;
    s.on_order_update(&fill).unwrap();
    c.execution.yes_position_qty = ioc.quantity;
    s.on_order_update(&fill).unwrap();
    s.recheck_limits(&c.execution);
    assert_eq!(s.retiring_orders().count(), 1);
    assert_eq!(s.take_withdrawal().unwrap().reason, "target_reached");
    assert!(s.decide(&c).unwrap().is_empty());
}

#[test]
fn maker_reprices_during_ioc_and_taker_starts_during_replacement() {
    let mut s = strategy(Mixed);
    let mut c = signal(0.995, 0.96, 0.99);
    let orders = s.decide(&c).unwrap();
    let [ioc, maker] = orders.as_slice() else {
        panic!("两路都应发单")
    };
    s.register_order("ioc", ioc).unwrap();
    s.register_order("old", maker).unwrap();
    s.on_order_update(&update(Accepted, "old", 1)).unwrap();
    c.execution.pending_yes_qty = ioc.quantity + maker.quantity;
    c.market.yes_bid = 0.98;
    let replacement = s.decide(&c).unwrap();
    assert_eq!(amounts(&replacement), [(0.98, 12.22)]);
    s.register_order("new", &replacement[0]).unwrap();
    c.execution.pending_yes_qty += replacement[0].quantity;
    assert!(s.decide(&c).unwrap().is_empty());
    s.on_order_update(&update(Canceled, "ioc", 2)).unwrap();
    c.execution.pending_yes_qty -= ioc.quantity;
    let retry = s.decide(&c).unwrap();
    assert_eq!(amounts(&retry), [(0.99, 10.)]);
    s.register_order("retry", &retry[0]).unwrap();
    c.execution.pending_yes_qty += retry[0].quantity;
    s.on_order_update(&update(Accepted, "new", 3)).unwrap();
    assert_eq!(s.retiring_orders().next().unwrap().client_order_id, "old");
    assert!(s.decide(&c).unwrap().is_empty());
}

#[test]
fn five_share_mixed_profile_can_fill_both_makers_and_one_ioc() {
    let mut s = TailV2Strategy::new(TailV2Config {
        base_quantity: 5.,
        max_probability_multiplier: 1.,
        max_price_multiplier: 2.,
        ..Default::default()
    })
    .unwrap();
    let mut c = signal(0.995, 0.95, 0.);
    c.execution.free_collateral = 25.;
    let old = s.decide(&c).unwrap().remove(0);
    assert_eq!(old.quantity, 7.22);
    s.register_order("old", &old).unwrap();
    s.on_order_update(&update(Accepted, "old", 1)).unwrap();
    c.execution.pending_yes_qty = old.quantity;
    c.market.yes_bid = 0.98;
    c.market.yes_ask = 0.99;
    c.execution.free_collateral = 8.;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.99, 5.), (0.98, 3.11)]);
    c.execution.free_collateral = 25. - old.quantity * 0.95;
    let orders = s.decide(&c).unwrap();
    assert_eq!(amounts(&orders), [(0.99, 5.), (0.98, 5.55)]);
    for (id, order) in ["ioc", "new"].into_iter().zip(&orders) {
        s.register_order(id, order).unwrap();
        c.execution.pending_yes_qty += order.quantity;
        c.execution.free_collateral -= order.quantity * order.limit_price.unwrap();
    }
    common::approx(c.execution.pending_yes_qty, 17.77);
    common::approx(c.execution.free_collateral, 7.752);
    assert!(s.decide(&c).unwrap().is_empty());
    assert_eq!(s.retiring_orders().count(), 0);
    s.on_order_update(&update(Accepted, "new", 2)).unwrap();
    assert_eq!(s.retiring_orders().next().unwrap().client_order_id, "old");
    for (id, qty) in [("ioc", 5.), ("new", 5.55), ("old", 7.22)] {
        let mut fill = update(Filled, id, 3);
        fill.filled_quantity = qty;
        s.on_order_update(&fill).unwrap();
    }
    c.execution.yes_position_qty = 17.77;
    c.execution.pending_yes_qty = 0.;
    assert!(s.decide(&c).unwrap().is_empty());
    assert!(!s.within_cap(&c.execution));
}

#[test]
fn fixed_limits_allow_overlap_without_a_ratio_cap_but_never_reuse_cash() {
    let mut s = TailV2Strategy::new(TailV2Config {
        base_quantity: 3000.,
        max_price_multiplier: 1.,
        max_probability_multiplier: 1.,
        ..Default::default()
    })
    .unwrap();
    let mut c = signal(0.995, 0.98, 0.99);
    c.execution.free_collateral = 1088.;
    assert_eq!(
        amounts(&s.decide(&c).unwrap()),
        [(0.99, 1000.), (0.98, 100.)]
    );
    c.execution.free_collateral = 3000.;
    assert_eq!(
        amounts(&s.decide(&c).unwrap()),
        [(0.99, 1000.), (0.98, 500.)]
    );
    c.execution.yes_position_qty = 2950.;
    let orders = s.decide(&c).unwrap();
    assert_eq!(amounts(&orders), [(0.99, 50.), (0.98, 50.)]);
    for (id, order) in ["ioc", "maker"].into_iter().zip(&orders) {
        s.register_order(id, order).unwrap();
    }
    c.execution.pending_yes_qty = 100.;
    assert!(s.within_cap(&c.execution));
    assert!(s.decide(&c).unwrap().is_empty());
    assert_eq!(s.retiring_orders().count(), 0);
    let mut fill = update(Filled, "ioc", 1);
    fill.filled_quantity = 50.;
    s.on_order_update(&fill).unwrap();
    c.execution.yes_position_qty = 3000.;
    c.execution.pending_yes_qty = 50.;
    assert!(s.decide(&c).unwrap().is_empty());
    assert_eq!(s.retiring_orders().count(), 1);
    fill.client_order_id = "maker".into();
    s.on_order_update(&fill).unwrap();
    c.execution.yes_position_qty = 3050.;
    c.execution.pending_yes_qty = 0.;
    assert!(s.decide(&c).unwrap().is_empty());
}

#[test]
fn restored_legacy_ioc_reserves_unknown_quantity_and_cannot_start_another_batch() {
    let mut s = strategy(Mixed);
    let mut c = signal(0.995, 0.98, 0.99);
    s.lock_side("market", Outcome::Yes).unwrap();
    let mut state = serde_json::to_value(s.snapshot_state()).unwrap();
    state["tail_v2_markets"]["market"]["ioc"] = serde_json::json!(["old"]);
    s.restore_state(serde_json::from_value(state).unwrap())
        .unwrap();
    c.execution.pending_yes_qty = 10.;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.98, 2.22)]);
    s.on_order_update(&update(Canceled, "old", 1)).unwrap();
    c.execution.pending_yes_qty = 0.;
    assert_eq!(
        amounts(&s.decide(&c).unwrap()),
        [(0.99, 10.), (0.98, 12.22)]
    );
}

#[test]
fn reached_replacement_target_does_not_retire_a_valid_original_on_late_ack() {
    let mut s = strategy(Mixed);
    let mut c = signal(0.995, 0.96, 0.);
    let old = s.decide(&c).unwrap().remove(0);
    s.register_order("old", &old).unwrap();
    s.on_order_update(&update(Accepted, "old", 1)).unwrap();
    c.market.yes_bid = 0.99;
    let new = s.decide(&c).unwrap().remove(0);
    s.register_order("new", &new).unwrap();
    c.execution.pending_yes_qty = old.quantity + new.quantity;
    c.execution.yes_position_qty = new.quantity;
    s.recheck_limits(&c.execution);
    s.on_order_update(&update(Accepted, "new", 2)).unwrap();
    s.snapshot_state().validate().unwrap();
    let mut retiring = s.retiring_orders();
    assert_eq!(retiring.next().unwrap().client_order_id, "new");
    assert!(retiring.next().is_none());
}

#[test]
fn custom_batch_caps_clip_the_last_level_and_reject_extra_orders() {
    let mut s = TailV2Strategy::new(TailV2Config {
        max_taker_batch_quantity: 11.5,
        max_maker_order_quantity: 5.,
        ..Default::default()
    })
    .unwrap();
    let c = signal(0.995, 0.96, 0.97);
    let orders = s.decide(&c).unwrap();
    assert_eq!(amounts(&orders), [(0.99, 10.), (0.98, 1.5), (0.96, 5.)]);
    for (id, o) in ["first", "second", "maker"].into_iter().zip(&orders) {
        s.register_order(id, o).unwrap();
    }
    assert!(s.register_order("extra", &orders[1]).is_err());
    assert!(s.register_order("duplicate", &orders[2]).is_err());
    let mut c = c;
    c.execution.yes_position_qty = 10.;
    assert!(!s.can_dispatch_ioc(&c, 0.99));
    assert!(s.can_dispatch_ioc(&c, 0.98));
    c.market.yes_ask = 0.;
    assert!(!s.can_dispatch_ioc(&c, 0.98));
}

#[test]
fn same_price_maker_waits_for_cancel_confirmation_even_with_spare_capacity() {
    let mut s = strategy(Maker);
    let mut c = signal(0.995, 0.98, 0.);
    for (id, bid) in [("a", 0.98), ("b", 0.99)] {
        c.market.yes_bid = bid;
        s.retire_all();
        let order = s.decide(&c).unwrap().remove(0);
        s.register_order(id, &order).unwrap();
        c.execution.pending_yes_qty += order.quantity;
    }
    s.retire_all();
    assert_eq!(s.retiring_orders().count(), 2);
    assert!(s.decide(&c).unwrap().is_empty());
    c.market.yes_bid = 0.98;
    assert!(s.decide(&c).unwrap().is_empty());
    s.on_order_update(&update(Canceled, "a", 1)).unwrap();
    c.execution.pending_yes_qty = 10.;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.98, 12.22)]);
}

#[test]
fn no_match_rechecks_mixed_mode_without_resending_the_same_ioc() {
    let mut s = strategy(Mixed);
    let c = signal(0.995, 0.98, 0.99);
    let ioc = s.decide(&c).unwrap().remove(0);
    s.register_order("a", &ioc).unwrap();
    let mut rejected = update(Rejected, "a", 1);
    rejected.reason = "noMarketMatch".into();
    assert!(s.apply_order_update(&rejected).unwrap());
    s.suppress_rejected_quote(&ioc, true);
    let maker = s.decide(&c).unwrap();
    assert_eq!(maker.len(), 1);
    assert!(maker[0].post_only);
}

#[test]
fn order_limits_clip_each_maker_and_the_whole_taker_ladder_but_not_the_position_target() {
    let mut cfg: TailV2Config = serde_json::from_str(r#"{"base_quantity":600}"#).unwrap();
    assert_eq!(cfg.max_maker_order_quantity, 500.);
    assert_eq!(cfg.max_taker_batch_quantity, 1000.);
    let mut c = signal(0.995, 0.89, 0.90);
    c.execution.free_collateral = 4000.;
    cfg.execution_mode = Maker;
    let mut maker = TailV2Strategy::new(cfg.clone()).unwrap();
    assert_eq!(amounts(&maker.decide(&c).unwrap()), [(0.89, 500.)]);
    c.execution.yes_position_qty = 1400.;
    assert_eq!(amounts(&maker.decide(&c).unwrap()), [(0.89, 400.)]);

    cfg.execution_mode = Taker;
    let mut taker = TailV2Strategy::new(cfg).unwrap();
    c.execution.yes_position_qty = 0.;
    assert_eq!(
        amounts(&taker.decide(&c).unwrap()),
        [(0.99, 600.), (0.98, 133.33), (0.97, 133.33), (0.96, 133.34)]
    );
    c.pricing.up_probability = 1.;
    assert_eq!(amounts(&taker.decide(&c).unwrap()), [(0.99, 1000.)]);
    c.execution.yes_position_qty = 1000.;
    assert_eq!(
        taker
            .decide(&c)
            .unwrap()
            .iter()
            .map(|o| o.quantity)
            .sum::<f64>(),
        1000.
    );
}

#[test]
fn validates_configuration_and_floors_large_orders_to_signable_precision() {
    for patch in [
        serde_json::json!({"max_orders_per_batch":6}),
        serde_json::json!({"max_maker_order_quantity":0}),
        serde_json::json!({"max_taker_batch_quantity":-1}),
        serde_json::json!({"execution_mode":"both"}),
        serde_json::json!({"base_quantity":0}),
        serde_json::json!({"probability_threshold":1.}),
        serde_json::json!({"cancel_probability_threshold":0.999}),
        serde_json::json!({"min_distance_bps":-1.}),
        serde_json::json!({"max_price_multiplier":0.9}),
        serde_json::json!({"max_multiplier_price":0.955}),
        serde_json::json!({"unknown":true}),
    ] {
        assert!(!serde_json::from_value::<TailV2Config>(patch).is_ok_and(|c| c.validate().is_ok()));
    }
    let mut s = TailV2Strategy::new(TailV2Config {
        base_quantity: 500.,
        max_maker_order_quantity: 3000.,
        ..Default::default()
    })
    .unwrap();
    let mut c = signal(1., 0.90, 0.);
    c.execution.free_collateral = 3000.;
    c.execution.yes_position_qty = 0.01;
    assert_eq!(amounts(&s.decide(&c).unwrap()), [(0.90, 2999.9)]);
}

#[test]
fn maker_reprices_from_external_depth_without_chasing_its_own_quote() {
    for no in [false, true] {
        let mut c = if no {
            signal(0.005, 0., 0.02)
        } else {
            signal(0.995, 0.98, 0.)
        };
        let mut s = strategy(Maker);
        let old = s.decide(&c).unwrap().remove(0);
        s.register_order("old", &old).unwrap();
        let mut partial = update(PartiallyFilled, "old", 1);
        partial.instrument_id = old.instrument_id.clone();
        partial.filled_quantity = 2.;
        s.on_order_update(&partial).unwrap();
        let remaining = old.quantity - 2.;
        if no {
            c.execution.no_position_qty = 2.;
            c.execution.pending_no_qty = remaining;
        } else {
            c.execution.yes_position_qty = 2.;
            c.execution.pending_yes_qty = remaining;
        }
        for (quantity, next_price, expected) in [
            (remaining + 0.01, Some(0.90), None),
            (remaining, None, None),
            (remaining, Some(0.97), None),
            (remaining, Some(0.96), Some(0.97)),
            (remaining, Some(0.90), Some(0.91)),
        ] {
            let depth = Some(BidDepth {
                quantity,
                next_price,
            });
            if no {
                c.market.no_bid_depth = depth;
            } else {
                c.market.yes_bid_depth = depth;
            }
            let orders = s.decide(&c).unwrap();
            assert_eq!(orders.first().and_then(|o| o.limit_price), expected);
            assert_eq!(s.retiring_orders().count(), 0);
        }
        let new = s.decide(&c).unwrap().remove(0);
        assert_eq!(new.quantity, 25.77);
        s.register_order("new", &new).unwrap();
        assert_eq!(s.moved_maker(&c.market), None);
        if no {
            c.market.no_bid = 0.99;
        } else {
            c.market.yes_bid = 0.99;
        }
        assert_eq!(s.moved_maker(&c.market), Some("new"));
        assert!(s.decide(&c).unwrap().is_empty());
    }
}

#[test]
fn replacement_waits_for_acceptance_and_never_stacks_a_third_maker() {
    let mut c = signal(1., 0.90, 0.);
    c.execution.free_collateral = 200.;
    let mut s = strategy(Maker);
    let old = s.decide(&c).unwrap().remove(0);
    s.register_order("old", &old).unwrap();
    c.execution.pending_yes_qty = old.quantity;
    c.market.yes_bid = 0.99;
    assert!(s.decide(&c).unwrap().is_empty());
    s.on_order_update(&update(Accepted, "old", 1)).unwrap();
    let new = s.decide(&c).unwrap().remove(0);
    assert_eq!((new.limit_price, new.quantity), (Some(0.99), 20.));
    s.register_order("new", &new).unwrap();
    c.execution.pending_yes_qty += new.quantity;
    s.on_order_update(&update(Submitted, "new", 2)).unwrap();
    c.market.yes_bid = 0.95;
    assert!(s.decide(&c).unwrap().is_empty());
    assert_eq!(s.retiring_orders().count(), 0);
    let state = serde_json::to_vec(&s.snapshot_state()).unwrap();
    for (status, id, filled, canceled) in [
        (Accepted, "new", 0., Some("old")),
        (PartiallyFilled, "new", 1., Some("old")),
        (Filled, "new", new.quantity, Some("old")),
        (Rejected, "new", 0., None),
        (Denied, "new", 0., None),
        (Canceled, "new", 0., None),
        (PartiallyFilled, "old", 1., Some("new")),
        (Filled, "old", old.quantity, Some("new")),
    ] {
        s.restore_state(serde_json::from_slice(&state).unwrap())
            .unwrap();
        let mut u = update(status, id, 3);
        u.filled_quantity = filled;
        s.on_order_update(&u).unwrap();
        s.snapshot_state().validate().unwrap();
        assert_eq!(
            s.retiring_orders()
                .next()
                .map(|o| o.client_order_id.as_str()),
            canceled
        );
        assert_eq!(
            s.take_withdrawal()
                .as_ref()
                .map(|w| w.client_order_id.as_str()),
            canceled
        );
        if status == Accepted {
            assert!(s.decide(&c).unwrap().is_empty());
            s.on_order_update(&update(Canceled, "old", 4)).unwrap();
            let mut after = c.clone();
            after.execution.pending_yes_qty = new.quantity;
            // 撤掉的是 90¢，回执前已看到的 95¢ 买一可以立即用于改价。
            let next = s.decide(&after).unwrap().remove(0);
            assert_eq!(next.limit_price, Some(0.96));
            s.register_order("next", &next).unwrap();
            assert_eq!(s.moved_maker(&after.market), None);
        } else if canceled.is_none() {
            assert!(s.has_resting_maker("market"));
        }
    }
    s.restore_state(serde_json::from_slice(&state).unwrap())
        .unwrap();
    c.pricing.up_probability = 0.989;
    assert!(s.decide(&c).unwrap().is_empty());
    assert_eq!(s.retiring_orders().count(), 2);
    assert_eq!(s.take_withdrawal().unwrap().reason, "fair_below_threshold");
    assert_eq!(s.take_withdrawal().unwrap().reason, "fair_below_threshold");
}

#[test]
fn stale_bid_only_blocks_repricing_on_the_last_canceled_side_and_price() {
    for (initial, stale_98) in [
        (signal(1., 0.98, 0.), None),
        (signal(0., 0., 0.02), Some(0.98)),
    ] {
        let mut s = strategy(Maker);
        // 回放时较早的 94¢ 撤单可能后到，不能覆盖最近的 98¢。
        for (ctx, id, ts) in [
            (initial, "latest", 30),
            (signal(1., 0.94, 0.), "earlier", 20),
        ] {
            let old = s.decide(&ctx).unwrap().remove(0);
            s.register_order(id, &old).unwrap();
            s.retire_all();
            let mut cancel = update(Canceled, id, ts);
            cancel.instrument_id = old.instrument_id;
            s.on_order_update(&cancel).unwrap();
        }

        let mut c = signal(1., 0.91, 0.);
        let new = s.decide(&c).unwrap().remove(0);
        s.register_order("new", &new).unwrap();
        s.on_order_update(&update(Accepted, "new", 40)).unwrap();
        c.execution.pending_yes_qty = new.quantity;
        for (ts, bid, expected) in [
            (29, 0.98, stale_98),
            (30, 0.98, stale_98),
            (30, 0.94, Some(0.94)),
            (31, 0.98, Some(0.98)),
        ] {
            c.market.book_timestamp_ns = ts;
            c.market.yes_bid = bid;
            let orders = s.decide(&c).unwrap();
            assert_eq!(orders.first().and_then(|o| o.limit_price), expected);
        }
    }
}

#[test]
fn maker_never_crosses_the_ask_or_exceeds_the_price_ceiling() {
    let mut s = strategy(Maker);
    let mut c = signal(0.995, 0.995, 0.);
    c.market.tick_size = Some(0.005);
    assert!(s.decide(&c).unwrap().is_empty());
    c.market.yes_bid = 0.98;
    let old = s.decide(&c).unwrap().remove(0);
    s.register_order("old", &old).unwrap();
    s.on_order_update(&update(Accepted, "old", 1)).unwrap();
    c.market.yes_bid = 0.90;
    c.market.yes_ask = 0.905;
    assert!(s.decide(&c).unwrap().is_empty());
    c.market.yes_ask = 0.91;
    assert_eq!(s.decide(&c).unwrap()[0].limit_price, Some(0.905));
    c.market.tick_size = Some(0.01);
    c.market.yes_bid = 0.69;
    assert_eq!(s.decide(&c).unwrap()[0].limit_price, Some(0.70));
}

#[test]
fn every_maker_price_keeps_its_place_when_only_the_resting_signal_is_valid() {
    for no in [false, true] {
        for price in [0.15, 0.52, 0.90, 0.97, 0.99] {
            let mut s = strategy(Maker);
            let mut c = if no {
                signal(0.004, 0., 1. - price)
            } else {
                signal(0.996, price, 0.)
            };
            let order = s.decide(&c).unwrap().remove(0);
            s.register_order("a", &order).unwrap();
            if no {
                c.execution.pending_no_qty = order.quantity;
                c.market.no_bid = 0.87;
                c.market.yes_ask = 0.13;
            } else {
                c.execution.pending_yes_qty = order.quantity;
                c.market.yes_bid = 0.87;
                c.market.no_ask = 0.13;
            }
            assert_eq!(s.moved_maker(&c.market), Some("a"));
            assert!(s.decide(&c).unwrap().is_empty());
            assert!(s.has_resting_maker("market"));
            let mut ack = update(Accepted, "a", 1);
            ack.instrument_id = order.instrument_id.clone();
            s.on_order_update(&ack).unwrap();
            assert_eq!(s.moved_maker(&c.market), None);
            c.market.spot = c.market.strike;
            c.market.book_age_ns = 25 * common::SECOND;
            for p in [0.994, 0.99, 0.989999] {
                c.pricing.up_probability = if no { 1. - p } else { p };
                c.pricing.down_probability = if no { p } else { 1. - p };
                assert!(s.decide(&c).unwrap().is_empty());
                assert_eq!(s.has_resting_maker("market"), p >= 0.99);
            }
        }
    }
}

#[test]
fn configured_spot_grace_never_funds_a_new_order_or_delays_a_fair_exit() {
    for (limit, age, keep) in [
        (1_000_000_000, 1_000_000_001, false),
        (1_005_000_000, 1_005_000_001, false),
        (1_020_000_000, 1_020_000_000, true),
        (1_020_000_000, 1_020_000_001, false),
        (2_000_000_000, 2_000_000_000, true),
        (5_000_000_000, 2_000_000_001, false),
    ] {
        let mut s = strategy(Mixed);
        s.set_input_limits(common::SECOND, limit);
        let mut c = signal(0.995, 0.98, 0.);
        let maker = s.decide(&c).unwrap().remove(0);
        s.register_order("maker", &maker).unwrap();
        c.execution.pending_yes_qty = maker.quantity;
        c.pricing.up_probability = 1.;
        c.market.yes_ask = 0.99;
        c.market.no_bid = 0.01;
        c.market.spot_age_ns = age;
        assert!(s.decide(&c).unwrap().is_empty());
        assert!(!s.entry_confirmed);
        assert_eq!(s.has_resting_maker("market"), keep);
        c.pricing.up_probability = 0.989;
        s.recheck_on_timer(&c).unwrap();
        assert!(!s.has_resting_maker("market"));
        assert_eq!(s.snapshot_limits_ns("market").1, common::SECOND);
    }
}
