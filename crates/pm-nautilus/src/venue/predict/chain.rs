use super::orders::exchange;
use alloy::sol_types::SolCall;
use alloy_primitives::{Address, U256};
use anyhow::{Result, ensure};
use pm_contracts::OrderSide;
use serde::{Deserialize, Serialize};
use std::str::FromStr;

alloy::sol! {
    function allowance(address owner, address spender) external view returns (uint256);
    function balanceOf(address owner) external view returns (uint256);
    function balanceOfBatch(address[] owners, uint256[] ids) external view returns (uint256[]);
    function isApprovedForAll(address owner, address operator) external view returns (bool);
    function approve(address spender, uint256 amount) external returns (bool);
    function setApprovalForAll(address operator, bool approved) external;
    function ecdsaValidatorStorage(address account) external view returns (address owner);
}

pub fn validator(chain_id: u64) -> Result<Address> {
    ensure!(matches!(chain_id, 56 | 97), "Unsupported Predict chain");
    Ok(Address::from_str(
        "0x845ADb2C711129d4f3966735eD98a9F09fC4cE57",
    )?)
}

pub fn validator_owner_data(account: Address) -> Vec<u8> {
    ecdsaValidatorStorageCall { account }.abi_encode()
}

pub fn validator_owner(bytes: &[u8]) -> Result<Address> {
    ensure!(
        bytes.len() == 32,
        "Predict Account owner response length invalid"
    );
    ecdsaValidatorStorageCall::abi_decode_returns_validate(bytes)
        .map_err(|_| anyhow::anyhow!("Predict Account owner response invalid"))
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Approval {
    pub token: Address,
    pub spender: Address,
    pub erc1155: bool,
}

pub fn collateral(chain_id: u64) -> Result<Address> {
    Ok(Address::from_str(match chain_id {
        56 => "0x55d398326f99059fF775485246999027B3197955",
        97 => "0xB32171ecD878607FFc4F8FC0bCcE6852BB3149E0",
        _ => anyhow::bail!("Unsupported Predict chain"),
    })?)
}

pub fn conditional_tokens(chain_id: u64, neg: bool, yield_bearing: bool) -> Result<Address> {
    Ok(Address::from_str(
        pm_contracts::auxiliary::predict_conditional_tokens(chain_id, neg, yield_bearing)?,
    )?)
}

pub fn approvals(
    chain: u64,
    neg: bool,
    yield_bearing: bool,
    side: OrderSide,
) -> Result<Vec<Approval>> {
    let mut steps = Vec::new();
    let exchange = exchange(chain, neg, yield_bearing)?;
    let token = conditional_tokens(chain, neg, yield_bearing)?;
    if side == OrderSide::Sell {
        steps.push(Approval {
            token,
            spender: exchange,
            erc1155: true,
        });
    }
    if neg {
        let adapter = match (chain, yield_bearing) {
            (56, false) => "0xc3Cf7c252f65E0d8D88537dF96569AE94a7F1A6E",
            (56, true) => "0x41dCe1A4B8FB5e6327701750aF6231B7CD0B2A40",
            (97, false) => "0x285c1B939380B130D7EBd09467b93faD4BA623Ed",
            (97, true) => "0xb74aea04bdeBE912Aa425bC9173F9668e6f11F99",
            _ => anyhow::bail!("Unsupported Predict chain"),
        };
        steps.push(Approval {
            token,
            spender: Address::from_str(adapter)?,
            erc1155: true,
        });
    }
    if side == OrderSide::Buy {
        steps.push(Approval {
            token: collateral(chain)?,
            spender: exchange,
            erc1155: false,
        });
    }
    Ok(steps)
}

impl Approval {
    pub fn read_data(&self, owner: Address) -> Vec<u8> {
        if self.erc1155 {
            isApprovedForAllCall {
                owner,
                operator: self.spender,
            }
            .abi_encode()
        } else {
            allowanceCall {
                owner,
                spender: self.spender,
            }
            .abi_encode()
        }
    }
    pub fn write_data(&self, amount: U256) -> Vec<u8> {
        if self.erc1155 {
            setApprovalForAllCall {
                operator: self.spender,
                approved: true,
            }
            .abi_encode()
        } else {
            approveCall {
                spender: self.spender,
                amount,
            }
            .abi_encode()
        }
    }
    pub fn satisfied(&self, bytes: &[u8], required: U256) -> Result<bool> {
        ensure!(
            bytes.len() == 32,
            "Predict approval response length invalid"
        );
        if self.erc1155 {
            isApprovedForAllCall::abi_decode_returns_validate(bytes)
                .map_err(|_| anyhow::anyhow!("Predict approval boolean invalid"))
        } else {
            Ok(U256::from_be_slice(bytes) >= required)
        }
    }
}

pub fn balance_data(owner: Address) -> Vec<u8> {
    balanceOfCall { owner }.abi_encode()
}

pub fn outcome_balances_data(owner: Address, ids: &[U256]) -> Vec<u8> {
    balanceOfBatchCall {
        owners: vec![owner; ids.len()],
        ids: ids.to_vec(),
    }
    .abi_encode()
}

pub fn outcome_balances(bytes: &[u8], count: usize) -> Result<Vec<U256>> {
    // 动态数组必须完整对应请求，不能让短响应经 zip 静默漏掉仓位。
    ensure!(
        bytes.len() >= 64
            && bytes.len().is_multiple_of(32)
            && bytes.len() / 32 - 2 == count
            && U256::from_be_slice(&bytes[..32]) == U256::from(32)
            && U256::from_be_slice(&bytes[32..64]) == U256::from(count),
        "Predict outcome balance array invalid"
    );
    balanceOfBatchCall::abi_decode_returns_validate(bytes)
        .map_err(|_| anyhow::anyhow!("Predict outcome balances invalid"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn outcome_batch_requires_exact_offsets_length_and_token_order() {
        let ids = [U256::from(456), U256::from(123)];
        let data = outcome_balances_data(Address::repeat_byte(0x11), &ids);
        use alloy_primitives::hex::encode;
        let owner = format!("{:024}{}", 0, "11".repeat(20));
        assert_eq!(
            encode(&data),
            format!(
                "4e1273f4{0:064x}{1:064x}{2:064x}{owner}{owner}{2:064x}{3:064x}{4:064x}",
                64, 160, 2, 456, 123
            )
        );
        let mut reply = [U256::from(32), U256::from(2), U256::MAX, U256::ZERO]
            .map(|n| n.to_be_bytes::<32>())
            .concat();
        assert_eq!(
            outcome_balances(&reply, 2).unwrap(),
            [U256::MAX, U256::ZERO]
        );
        assert!(outcome_balances(&reply, 1).is_err());
        assert!(outcome_balances(&reply[..96], 2).is_err());
        assert!(outcome_balances(&[], 1).is_err());
        reply[31] = 64;
        assert!(outcome_balances(&reply, 2).is_err());
        reply[31] = 32;
        reply[63] = 1;
        assert!(outcome_balances(&reply, 2).is_err());
    }

    #[test]
    fn approval_scope_includes_neg_risk_adapter_for_both_sides() {
        for chain in [56, 97] {
            for yield_bearing in [false, true] {
                for neg in [false, true] {
                    let buy = approvals(chain, neg, yield_bearing, OrderSide::Buy).unwrap();
                    let sell = approvals(chain, neg, yield_bearing, OrderSide::Sell).unwrap();
                    assert_eq!(buy.len(), if neg { 2 } else { 1 });
                    assert_eq!(sell.len(), buy.len());
                    assert!(!buy.last().unwrap().erc1155);
                    assert!(sell.iter().all(|s| s.erc1155));
                    let erc20 = buy.last().unwrap();
                    assert!(
                        !erc20
                            .satisfied(&U256::from(9).to_be_bytes::<32>(), U256::from(10))
                            .unwrap()
                    );
                    assert!(
                        erc20
                            .satisfied(&U256::from(10).to_be_bytes::<32>(), U256::from(10))
                            .unwrap()
                    );
                    assert!(
                        sell[0]
                            .satisfied(&U256::from(1).to_be_bytes::<32>(), U256::ZERO)
                            .unwrap()
                    );
                    assert!(sell[0].satisfied(&[2; 32], U256::ZERO).is_err());
                    assert_eq!(
                        &erc20.read_data(Address::ZERO)[..4],
                        &allowanceCall::SELECTOR
                    );
                }
            }
        }
    }
}
