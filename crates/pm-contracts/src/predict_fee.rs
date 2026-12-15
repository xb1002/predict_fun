//! Predict 份额费用的精确整数计算；只在需要执行/校验的 crate 中启用 feature。
use alloy_primitives::U256;
use serde::{Deserialize, Serialize};
use std::{error::Error, fmt};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FeeAsset {
    Shares,
    Collateral,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct FillFee {
    pub amount: U256,
    pub asset: FeeAsset,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PredictFeeError(&'static str);
impl fmt::Display for PredictFeeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl Error for PredictFeeError {}
fn error(message: &'static str) -> PredictFeeError {
    PredictFeeError(message)
}

pub fn estimate_fee(
    side: crate::OrderSide,
    quantity: U256,
    price: U256,
    bps: u32,
    maker: bool,
) -> Result<FillFee, PredictFeeError> {
    let one = U256::from(1_000_000_000_000_000_000u64);
    if !(price > U256::ZERO && price < one && bps <= 10_000) {
        return Err(error("Predict invalid fee basis"));
    }
    let asset = if side == crate::OrderSide::Buy {
        FeeAsset::Shares
    } else {
        FeeAsset::Collateral
    };
    let numerator = quantity
        .checked_mul(price.min(one - price))
        .and_then(|n| n.checked_mul(U256::from(if maker { 0 } else { bps })))
        .ok_or_else(|| error("Predict fee calculation overflow"))?;
    let denominator = U256::from(10_000)
        * if side == crate::OrderSide::Buy {
            price
        } else {
            one
        };
    Ok(FillFee {
        amount: numerator / denominator,
        asset,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NormalizedFill {
    pub gross_outcome_shares: U256,
    pub net_outcome_shares: U256,
    pub collateral_fee: U256,
}

pub fn normalize_fill(
    side: crate::OrderSide,
    gross: U256,
    fee: FillFee,
) -> Result<NormalizedFill, PredictFeeError> {
    if !(fee.amount <= gross || fee.asset == FeeAsset::Collateral) {
        return Err(error("Predict fee exceeds fill"));
    }
    let net = match (side, fee.asset) {
        (crate::OrderSide::Buy, FeeAsset::Shares) => gross - fee.amount,
        (crate::OrderSide::Sell, FeeAsset::Shares) => gross
            .checked_add(fee.amount)
            .ok_or_else(|| error("Predict normalized sell fill overflow"))?,
        (_, FeeAsset::Collateral) => gross,
    };
    if !(net > U256::ZERO || gross == U256::ZERO) {
        return Err(error("Predict normalized fill is negative"));
    }
    Ok(NormalizedFill {
        gross_outcome_shares: gross,
        net_outcome_shares: net,
        collateral_fee: (fee.asset == FeeAsset::Collateral)
            .then_some(fee.amount)
            .unwrap_or(U256::ZERO),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    const GROSS: U256 = U256::from_limbs([1_000, 0, 0, 0]);
    const FEE: U256 = U256::from_limbs([10, 0, 0, 0]);
    #[test]
    fn integer_fee_vectors_cover_role_asset_and_boundaries() {
        let one = U256::from(1_000_000_000_000_000_000u64);
        for p in [one / U256::from(4), one / U256::from(2)] {
            assert_eq!(
                estimate_fee(crate::OrderSide::Buy, one, p, 200, false)
                    .unwrap()
                    .amount,
                one / U256::from(50)
            );
            assert_eq!(
                estimate_fee(crate::OrderSide::Sell, one, p, 200, false)
                    .unwrap()
                    .asset,
                FeeAsset::Collateral
            );
            assert_eq!(
                estimate_fee(crate::OrderSide::Buy, one, p, 200, true)
                    .unwrap()
                    .amount,
                U256::ZERO
            );
        }
        assert!(estimate_fee(crate::OrderSide::Buy, one, U256::ZERO, 200, false).is_err());
        assert!(
            estimate_fee(
                crate::OrderSide::Buy,
                U256::MAX,
                one / U256::from(2),
                200,
                false
            )
            .is_err()
        );
        assert_eq!(
            normalize_fill(
                crate::OrderSide::Buy,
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
                crate::OrderSide::Sell,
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
        assert!(
            normalize_fill(
                crate::OrderSide::Buy,
                U256::from(1),
                FillFee {
                    amount: U256::from(2),
                    asset: FeeAsset::Shares
                }
            )
            .is_err()
        );
    }
}
