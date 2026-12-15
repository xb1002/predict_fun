pub use pm_contracts::predict_fee::*;

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::U256;
    use pm_contracts::OrderSide;

    const GROSS: U256 = U256::from_limbs([1_000, 0, 0, 0]);
    const FEE: U256 = U256::from_limbs([10, 0, 0, 0]);

    #[test]
    fn estimated_fee_uses_integer_math_role_and_asset() {
        let one = U256::from(1_000_000_000_000_000_000u64);
        for p in [one / U256::from(4), one / U256::from(2)] {
            let buy = estimate_fee(OrderSide::Buy, one, p, 200, false).unwrap();
            assert_eq!(buy.amount, one / U256::from(50));
            let sell = estimate_fee(OrderSide::Sell, one, p, 200, false).unwrap();
            assert_eq!(sell.asset, FeeAsset::Collateral);
            assert_eq!(sell.amount, p / U256::from(50));
            assert_eq!(
                estimate_fee(OrderSide::Buy, one, p, 200, true)
                    .unwrap()
                    .amount,
                U256::ZERO
            );
        }
        assert!(estimate_fee(OrderSide::Buy, one, U256::ZERO, 200, false).is_err());
        assert!(estimate_fee(OrderSide::Buy, one, one, 200, false).is_err());
        assert!(estimate_fee(OrderSide::Buy, one, one / U256::from(2), 10001, false).is_err());
        assert!(estimate_fee(OrderSide::Buy, U256::MAX, one / U256::from(2), 200, false).is_err());
    }

    #[test]
    fn buy_and_sell_share_fees_use_net_outcome_quantity() {
        assert_eq!(
            normalize_fill(
                OrderSide::Buy,
                GROSS,
                FillFee {
                    amount: FEE,
                    asset: FeeAsset::Shares
                }
            )
            .unwrap()
            .net_outcome_shares,
            U256::from(990)
        );
        assert_eq!(
            normalize_fill(
                OrderSide::Sell,
                GROSS,
                FillFee {
                    amount: FEE,
                    asset: FeeAsset::Shares
                }
            )
            .unwrap()
            .net_outcome_shares,
            U256::from(1_010)
        );
    }

    #[test]
    fn collateral_fee_does_not_change_outcome_quantity() {
        let normalized = normalize_fill(
            OrderSide::Buy,
            GROSS,
            FillFee {
                amount: FEE,
                asset: FeeAsset::Collateral,
            },
        )
        .unwrap();
        assert_eq!(normalized.net_outcome_shares, GROSS);
        assert_eq!(normalized.collateral_fee, FEE);
    }

    #[test]
    fn zero_is_valid_but_fee_larger_than_share_fill_is_rejected() {
        assert!(
            normalize_fill(
                OrderSide::Buy,
                U256::ZERO,
                FillFee {
                    amount: U256::ZERO,
                    asset: FeeAsset::Shares
                },
            )
            .is_ok()
        );
        assert!(
            normalize_fill(
                OrderSide::Buy,
                U256::from(1),
                FillFee {
                    amount: U256::from(2),
                    asset: FeeAsset::Shares
                },
            )
            .is_err()
        );
    }
}
