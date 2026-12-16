mod common;

use pm_contracts::{Outcome, Strategy};
use pm_strategies::SymmetricMakerV1Strategy;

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
