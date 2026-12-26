use alloy::{
    consensus::{SignableTransaction, TxLegacy},
    eips::eip2718::Encodable2718,
    signers::{SignerSync, local::Secp256k1Signer},
    sol_types::{SolStruct, eip712_domain},
};
use alloy_primitives::{Address, B256, U256};
use anyhow::{Result, ensure};
use pm_contracts::{
    OrderKind, OrderSide, Outcome, QuantityUnit, TimeInForce, TradeIntent, Validate,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use std::str::FromStr;

alloy::sol! {
    struct Kernel { bytes32 hash; }
    struct Order {
        uint256 salt;
        address maker;
        address signer;
        address taker;
        uint256 tokenId;
        uint256 makerAmount;
        uint256 takerAmount;
        uint256 expiration;
        uint256 nonce;
        uint256 feeRateBps;
        uint8 side;
        uint8 signatureType;
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarketMetadata {
    id: u64,
    trading_status: String,
    fee_rate_bps: u32,
    is_neg_risk: bool,
    is_yield_bearing: bool,
    decimal_precision: u8,
    outcomes: Vec<OutcomeMetadata>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OutcomeMetadata {
    index_set: u8,
    on_chain_id: String,
}

#[derive(Clone, Debug)]
pub struct ExecutionMarket {
    market: MarketMetadata,
    chain_id: u64,
    fetched_ns: i64,
    expiry_ns: i64,
    instrument_ids: [String; 2],
    tokens: [U256; 2],
}

impl ExecutionMarket {
    const MAX_AGE_NS: i64 = 30 * 60 * 1_000_000_000;

    pub fn matches_instruments(&self, yes: &str, no: &str, expiry_ns: i64) -> bool {
        self.instrument_ids[0] == yes && self.instrument_ids[1] == no && self.expiry_ns == expiry_ns
    }

    pub fn from_response(
        response: &Value,
        expected_market_id: u64,
        chain_id: u64,
        instrument_ids: [String; 2],
        fetched_ns: i64,
        expiry_ns: i64,
    ) -> Result<Self> {
        ensure!(matches!(chain_id, 56 | 97), "Unsupported Predict network");
        ensure!(
            fetched_ns >= 0 && fetched_ns < expiry_ns,
            "Expired Predict market"
        );
        let market: MarketMetadata = serde_json::from_value(response.clone())
            .map_err(|_| anyhow::anyhow!("Predict execution metadata missing or invalid"))?;
        ensure!(
            market.id == expected_market_id
                && matches!(
                    market.trading_status.as_str(),
                    "OPEN" | "MATCHING_NOT_ENABLED"
                ),
            "Predict market identity or status mismatch"
        );
        ensure!(
            market.fee_rate_bps <= 10_000 && (1..=4).contains(&market.decimal_precision),
            "Predict fee or precision invalid"
        );
        ensure!(
            market.outcomes.len() == 2
                && !instrument_ids[0].is_empty()
                && !instrument_ids[1].is_empty()
                && instrument_ids[0] != instrument_ids[1],
            "Invalid Predict outcome pair"
        );
        let token = |index| -> Result<U256> {
            let matches: Vec<_> = market
                .outcomes
                .iter()
                .filter(|o| o.index_set == index)
                .collect();
            ensure!(matches.len() == 1, "Predict outcome index mapping mismatch");
            let token = U256::from_str(&matches[0].on_chain_id)
                .map_err(|_| anyhow::anyhow!("Predict tokenId invalid"))?;
            ensure!(token != U256::ZERO, "Predict tokenId is zero");
            Ok(token)
        };
        let tokens = [token(1)?, token(2)?];
        ensure!(tokens[0] != tokens[1], "Duplicate Predict tokenId");
        Ok(Self {
            market,
            chain_id,
            fetched_ns,
            expiry_ns,
            instrument_ids,
            tokens,
        })
    }

    pub fn validate(&self, market_id: &str, chain_id: u64, now_ns: i64) -> Result<()> {
        ensure!(
            market_id == self.market.id.to_string() && chain_id == self.chain_id,
            "Predict execution market/network mismatch"
        );
        ensure!(now_ns < self.expiry_ns, "Predict market expired");
        ensure!(
            now_ns >= self.fetched_ns && now_ns - self.fetched_ns <= Self::MAX_AGE_NS,
            "Predict execution metadata expired"
        );
        Ok(())
    }

    pub fn exchange(&self) -> Address {
        exchange(
            self.chain_id,
            self.market.is_neg_risk,
            self.market.is_yield_bearing,
        )
        .expect("validated network")
    }

    pub fn flags(&self) -> (bool, bool) {
        (self.market.is_neg_risk, self.market.is_yield_bearing)
    }

    pub fn token(&self, outcome: Outcome) -> U256 {
        self.tokens[if outcome == Outcome::Yes { 0 } else { 1 }]
    }

    pub fn build_order(
        &self,
        intent: &TradeIntent,
        wallet: Address,
        salt: U256,
        nonce: U256,
        now_ns: i64,
        book: Option<&MarketBook>,
        slippage_bps: u16,
    ) -> Result<PreparedOrder> {
        intent.validate()?;
        let mut policy = OrderPolicy::for_intent(intent, slippage_bps)?;
        self.validate(&intent.market_id, self.chain_id, now_ns)?;
        ensure!(
            self.market.trading_status == "OPEN" || intent.post_only,
            "Predict matching-disabled market requires post-only LIMIT"
        );
        ensure!(
            intent.quantity_unit == QuantityUnit::Base,
            "Predict expects base-sized shares"
        );
        ensure!(
            intent.valid_until_ns.is_none_or(|expiry| expiry > now_ns),
            "Expired Predict intent"
        );
        let index = match intent.outcome {
            Outcome::Yes => 0,
            Outcome::No => 1,
        };
        ensure!(
            intent.instrument_id == self.instrument_ids[index],
            "Predict intent outcome/instrument mismatch"
        );
        let quantity = wei(&intent.quantity.to_string())?;
        ensure!(
            quantity == retain_significant(quantity, 5),
            "Predict quantity exceeds SDK precision"
        );
        let amounts = match intent.limit_price {
            Some(price) => {
                if intent.order_kind == OrderKind::Market {
                    ensure!(
                        intent.side == OrderSide::Buy && intent.time_in_force == TimeInForce::Ioc,
                        "Predict price protection requires MARKET IOC BUY"
                    );
                    // V1 由签名金额比限制买价，不能再用盘口最差价或全局滑点放宽上限。
                    policy.slippage_bps = 0;
                }
                let price = Decimal::from_str(&price.to_string())?;
                ensure!(
                    price.scale() <= u32::from(self.market.decimal_precision),
                    "Predict price exceeds market precision"
                );
                let price = wei(&price.to_string())?;
                ensure!(
                    price == retain_significant(price, 3),
                    "Predict price exceeds SDK precision"
                );
                limit_amounts(intent.side, price, quantity)?
            }
            None => {
                ensure!(
                    !intent.post_only,
                    "Predict market order cannot be post-only"
                );
                let book = book.ok_or_else(|| {
                    anyhow::anyhow!("Predict market order requires verified orderbook")
                })?;
                ensure!(
                    book.market_id == self.market.id
                        && book.chain_id == self.chain_id
                        && book.timestamp_ns <= now_ns
                        && now_ns - book.timestamp_ns <= 1_000_000_000,
                    "Predict market orderbook is stale or mismatched"
                );
                market_amounts(intent.side, quantity, book, slippage_bps)?
            }
        };
        ensure!(
            intent.side != OrderSide::Buy || amounts.maker_amount >= wei("1")?,
            "create_order_min_order_value_not_met"
        );
        // 签名按整秒过期，预留 5 秒传输时间。市场到期仍由运行层停单并撤单。
        const MIN_TTL_SECONDS: u64 = 120;
        const MAX_EXPIRATION: u64 = 4_102_444_800; // SDK 无截止时间时使用 2100-01-01 UTC。
        let now_seconds = u64::try_from(now_ns)?.div_ceil(1_000_000_000);
        let min_expiry = now_seconds + MIN_TTL_SECONDS;
        let mut expiration = u64::try_from(self.expiry_ns / 1_000_000_000)?.max(min_expiry + 5);
        if intent.order_kind == OrderKind::Market {
            expiration = expiration.min(now_seconds + 300);
        }
        if let Some(deadline) = intent.valid_until_ns {
            expiration = expiration.min(u64::try_from(deadline / 1_000_000_000)?);
        }
        expiration = expiration.min(MAX_EXPIRATION);
        ensure!(expiration >= min_expiry, "create_order_expiry_too_soon");
        Ok(PreparedOrder {
            order: Order {
                salt,
                maker: wallet,
                signer: wallet,
                taker: Address::ZERO,
                tokenId: self.tokens[index],
                makerAmount: amounts.maker_amount,
                takerAmount: amounts.taker_amount,
                expiration: U256::from(expiration),
                nonce,
                feeRateBps: U256::from(self.market.fee_rate_bps),
                side: if intent.side == OrderSide::Buy { 0 } else { 1 },
                signatureType: 0,
            },
            chain_id: self.chain_id,
            exchange: self.exchange(),
            price_per_share: amounts.price_per_share,
            policy,
        })
    }
}

pub struct PreparedOrder {
    pub order: Order,
    pub chain_id: u64,
    pub exchange: Address,
    pub price_per_share: U256,
    policy: OrderPolicy,
}

#[derive(Clone, Copy)]
struct OrderPolicy {
    kind: OrderKind,
    fill_or_kill: bool,
    post_only: bool,
    slippage_bps: u16,
}

impl OrderPolicy {
    fn for_intent(intent: &TradeIntent, slippage_bps: u16) -> Result<Self> {
        ensure!(slippage_bps <= 10_000, "Predict slippageBps exceeds 10000");
        ensure!(
            pm_contracts::order_capability(
                pm_contracts::auxiliary::Venue::Predict,
                intent.order_kind,
                intent.time_in_force,
                intent.post_only,
            ) == pm_contracts::OrderCapability::Implemented,
            "Unsupported Predict order combination"
        );
        ensure!(
            intent.time_in_force != TimeInForce::Gtd || intent.valid_until_ns.is_some(),
            "Predict GTD requires expiry"
        );
        Ok(Self {
            kind: intent.order_kind,
            fill_or_kill: intent.time_in_force == TimeInForce::Fok,
            post_only: intent.post_only,
            slippage_bps,
        })
    }
}

impl PreparedOrder {
    pub fn hash(&self) -> B256 {
        self.order.eip712_signing_hash(&eip712_domain! {
            name: "predict.fun CTF Exchange",
            version: "1",
            chain_id: self.chain_id,
            verifying_contract: self.exchange,
        })
    }
}

pub struct EoaSigner(Secp256k1Signer);

impl EoaSigner {
    pub fn sign_account_auth_message(
        &self,
        message: &str,
        chain_id: u64,
        deposit: Address,
    ) -> Result<String> {
        validate_auth_message(message)?;
        ensure!(deposit != self.address(), "Predict Account deposit invalid");
        self.account_signature(
            chain_id,
            deposit,
            alloy_primitives::eip191_hash_message(message),
        )
    }

    pub fn sign_predict_account(
        &self,
        prepared: &PreparedOrder,
        deposit: Address,
        validator_owner: Address,
    ) -> Result<SignedOrder> {
        ensure!(
            deposit != Address::ZERO
                && deposit != self.address()
                && validator_owner == self.address()
                && prepared.order.maker == deposit
                && prepared.order.signer == deposit
                && prepared.order.signatureType == 0
                && prepared.order.taker == Address::ZERO,
            "Predict Account deposit or signing owner mismatch"
        );
        validate_prepared(prepared)?;
        let hash = prepared.hash();
        Ok(SignedOrder {
            hash,
            signature: self.account_signature(prepared.chain_id, deposit, hash)?,
            order: order_json(&prepared.order),
            price_per_share: prepared.price_per_share.to_string(),
            policy: prepared.policy,
        })
    }

    fn account_signature(&self, chain_id: u64, deposit: Address, hash: B256) -> Result<String> {
        ensure!(
            matches!(chain_id, 56 | 97) && deposit != Address::ZERO,
            "Predict Account domain invalid"
        );
        let digest = Kernel { hash }.eip712_signing_hash(&eip712_domain! {
            name: "Kernel", version: "0.3.1", chain_id:chain_id, verifying_contract:deposit,
        });
        let signature = self
            .0
            .sign_message_sync(digest.as_slice())
            .map_err(|_| anyhow::anyhow!("Predict Account signing failed"))?;
        Ok(format!(
            "0x01{}{}",
            alloy_primitives::hex::encode(super::chain::validator(chain_id)?.as_slice()),
            signature.to_string().trim_start_matches("0x")
        ))
    }
    pub fn new(private_key: &str, expected_wallet: &str) -> Result<Self> {
        let signer = Secp256k1Signer::from_str(private_key)
            .map_err(|_| anyhow::anyhow!("Predict private key invalid"))?;
        let expected = Address::from_str(expected_wallet)
            .map_err(|_| anyhow::anyhow!("Predict walletAddress invalid"))?;
        ensure!(
            signer.address() == expected,
            "Predict signing wallet mismatch"
        );
        Ok(Self(signer))
    }

    pub fn address(&self) -> Address {
        self.0.address()
    }

    pub fn sign_auth_message(&self, message: &str) -> Result<String> {
        validate_auth_message(message)?;
        self.0
            .sign_message_sync(message.as_bytes())
            .map(|s| s.to_string())
            .map_err(|_| anyhow::anyhow!("Predict authentication signing failed"))
    }

    pub fn sign_transaction(
        &self,
        chain_id: u64,
        nonce: u64,
        gas_price: u128,
        gas_limit: u64,
        to: Address,
        data: Vec<u8>,
    ) -> Result<SignedTransaction> {
        ensure!(
            matches!(chain_id, 56 | 97) && to != Address::ZERO && gas_price > 0 && gas_limit > 0,
            "Predict transaction parameters invalid"
        );
        let tx = TxLegacy {
            chain_id: Some(chain_id),
            nonce,
            gas_price,
            gas_limit,
            to: to.into(),
            value: U256::ZERO,
            input: data.into(),
        };
        let signature = self
            .0
            .sign_hash_sync(&tx.signature_hash())
            .map_err(|_| anyhow::anyhow!("Predict transaction signing failed"))?;
        let signed = tx.into_signed(signature);
        Ok(SignedTransaction {
            hash: *signed.hash(),
            raw: alloy_primitives::hex::encode_prefixed(signed.encoded_2718()),
        })
    }

    pub fn sign(&self, prepared: &PreparedOrder) -> Result<SignedOrder> {
        ensure!(
            prepared.order.maker == self.address()
                && prepared.order.signer == self.address()
                && prepared.order.signatureType == 0
                && prepared.order.taker == Address::ZERO,
            "Predict EOA maker/signer mismatch"
        );
        validate_prepared(prepared)?;
        let hash = prepared.hash();
        let signature = self
            .0
            .sign_hash_sync(&hash)
            .map_err(|_| anyhow::anyhow!("Predict order signing failed"))?;
        ensure!(
            signature
                .recover_address_from_prehash(&hash)
                .map_err(|_| anyhow::anyhow!("Predict signature recovery failed"))?
                == self.address(),
            "Predict signature recovery mismatch"
        );
        Ok(SignedOrder {
            hash,
            signature: signature.to_string(),
            order: order_json(&prepared.order),
            price_per_share: prepared.price_per_share.to_string(),
            policy: prepared.policy,
        })
    }
}

fn validate_auth_message(message: &str) -> Result<()> {
    ensure!(
        message.starts_with("Please sign this message to log in.") && message.len() <= 2048,
        "Predict authentication message invalid"
    );
    Ok(())
}

fn validate_prepared(prepared: &PreparedOrder) -> Result<()> {
    ensure!(
        matches!(prepared.chain_id, 56 | 97) && prepared.order.side <= 1,
        "Predict order network or side invalid"
    );
    ensure!(
        [false, true]
            .into_iter()
            .any(
                |neg| [false, true].into_iter().any(|yield_bearing| exchange(
                    prepared.chain_id,
                    neg,
                    yield_bearing
                )
                .ok()
                    == Some(prepared.exchange))
            ),
        "Predict order exchange does not match network"
    );
    ensure!(
        prepared.order.tokenId != U256::ZERO
            && prepared.order.makerAmount != U256::ZERO
            && prepared.order.takerAmount != U256::ZERO
            && prepared.order.expiration <= U256::from(i64::MAX as u64)
            && prepared.order.feeRateBps <= U256::from(10_000),
        "Predict order amounts or fee invalid"
    );
    Ok(())
}

pub struct SignedOrder {
    pub hash: B256,
    signature: String,
    order: Value,
    pub price_per_share: String,
    policy: OrderPolicy,
}

pub struct SignedTransaction {
    pub hash: B256,
    raw: String,
}

impl SignedTransaction {
    pub fn rpc_params(&self) -> Value {
        serde_json::json!([self.raw])
    }
}

impl std::fmt::Debug for SignedOrder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignedPredictOrder")
            .field("hash", &self.hash)
            .finish_non_exhaustive()
    }
}

impl SignedOrder {
    pub fn payload(&self) -> Value {
        let mut order = self.order.clone();
        order["signature"] = self.signature.clone().into();
        order["hash"] = self.hash.to_string().into();
        let mut data = serde_json::json!({"order": order, "pricePerShare": self.price_per_share});
        match self.policy.kind {
            OrderKind::Limit => {
                data["strategy"] = "LIMIT".into();
                data["isPostOnly"] = self.policy.post_only.into();
            }
            OrderKind::Market => {
                data["strategy"] = "MARKET".into();
                data["isFillOrKill"] = self.policy.fill_or_kill.into();
                // 与 market_amounts 签名时使用的滑点保持一致。
                data["slippageBps"] = self.policy.slippage_bps.to_string().into();
                data["isMinAmountOut"] = false.into();
            }
        }
        serde_json::json!({"data": data})
    }
}

fn order_json(order: &Order) -> Value {
    serde_json::json!({
        "salt":order.salt.to_string(),"maker":order.maker.to_string(),"signer":order.signer.to_string(),
        "taker":order.taker.to_string(),"tokenId":order.tokenId.to_string(),
        "makerAmount":order.makerAmount.to_string(),"takerAmount":order.takerAmount.to_string(),
        "expiration":u64::try_from(order.expiration).expect("validated expiry"),"nonce":order.nonce.to_string(),
        "feeRateBps":order.feeRateBps.to_string(),"side":order.side,"signatureType":order.signatureType
    })
}

pub fn exchange(chain_id: u64, is_neg_risk: bool, is_yield_bearing: bool) -> Result<Address> {
    let contracts = match chain_id {
        56 => [
            "0x8BC070BEdAB741406F4B1Eb65A72bee27894B689",
            "0x6bEb5a40C032AFc305961162d8204CDA16DECFa5",
            "0x365fb81bd4A24D6303cd2F19c349dE6894D8d58A",
            "0x8A289d458f5a134bA40015085A8F50Ffb681B41d",
        ],
        97 => [
            "0x2A6413639BD3d73a20ed8C95F634Ce198ABbd2d7",
            "0x8a6B4Fa700A1e310b106E7a48bAFa29111f66e89",
            "0xd690b2bd441bE36431F6F6639D7Ad351e7B29680",
            "0x95D5113bc50eD201e319101bbca3e0E250662fCC",
        ],
        _ => anyhow::bail!("Unsupported Predict chainId"),
    };
    Ok(Address::from_str(
        contracts[usize::from(is_neg_risk) * 2 + usize::from(is_yield_bearing)],
    )?)
}

pub fn wei(value: &str) -> Result<U256> {
    let decimal = Decimal::from_str(value)
        .map_err(|_| anyhow::anyhow!("Predict amount is not decimal"))?
        .normalize();
    ensure!(
        decimal >= Decimal::ZERO && decimal.scale() <= 18,
        "Predict amount precision invalid"
    );
    let multiplier = U256::from(10).pow(U256::from(18 - decimal.scale()));
    Ok(U256::from(decimal.mantissa().unsigned_abs())
        .checked_mul(multiplier)
        .ok_or_else(|| anyhow::anyhow!("Predict amount overflow"))?)
}

fn retain_significant(value: U256, digits: usize) -> U256 {
    let drop = value.to_string().len().saturating_sub(digits);
    let divisor = (0..drop).fold(U256::from(1), |v, _| v * U256::from(10));
    value / divisor * divisor
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderAmounts {
    pub maker_amount: U256,
    pub taker_amount: U256,
    pub price_per_share: U256,
}

pub fn limit_amounts(side: OrderSide, price: U256, quantity: U256) -> Result<OrderAmounts> {
    let precision = U256::from(10).pow(U256::from(18));
    ensure!(
        price > U256::ZERO && price < precision && quantity >= wei("0.01")?,
        "Invalid Predict order amounts"
    );
    let price = retain_significant(price, 3);
    let qty = retain_significant(quantity, 5);
    let collateral = price
        .checked_mul(qty)
        .ok_or_else(|| anyhow::anyhow!("Predict collateral overflow"))?
        / precision;
    Ok(OrderAmounts {
        maker_amount: if side == OrderSide::Buy {
            collateral
        } else {
            qty
        },
        taker_amount: if side == OrderSide::Buy {
            qty
        } else {
            collateral
        },
        price_per_share: price,
    })
}

#[derive(Clone)]
pub struct MarketBook {
    pub market_id: u64,
    pub chain_id: u64,
    /// 本机接收快照的时间，用于限制持有快照后的时效。
    pub timestamp_ns: i64,
    /// 交易所盘口最后变化时间，用于识别更新顺序，不代表响应新鲜度。
    pub source_update_ns: i64,
    pub asks: Vec<(U256, U256)>,
    pub bids: Vec<(U256, U256)>,
}

pub fn market_amounts(
    side: OrderSide,
    quantity: U256,
    book: &MarketBook,
    slippage_bps: u16,
) -> Result<OrderAmounts> {
    ensure!(slippage_bps <= 10_000, "Predict slippageBps exceeds 10000");
    let levels = if side == OrderSide::Buy {
        &book.asks
    } else {
        &book.bids
    };
    ensure!(
        quantity >= wei("0.01")?,
        "Predict market quantity below SDK minimum"
    );
    let quantity = retain_significant(quantity, 5);
    let mut remaining = quantity;
    let mut weighted = U256::ZERO;
    let mut previous = None;
    let mut worst = U256::ZERO;
    let precision = wei("1")?;
    for &(price, size) in levels {
        ensure!(
            price > U256::ZERO && price < precision && size > U256::ZERO,
            "Predict invalid orderbook level"
        );
        if let Some(prev) = previous {
            ensure!(
                if side == OrderSide::Buy {
                    price >= prev
                } else {
                    price <= prev
                },
                "Predict orderbook sort mismatch"
            );
        }
        previous = Some(price);
        let fill = remaining.min(size);
        weighted = weighted
            .checked_add(
                price
                    .checked_mul(fill)
                    .ok_or_else(|| anyhow::anyhow!("Predict book amount overflow"))?,
            )
            .ok_or_else(|| anyhow::anyhow!("Predict book sum overflow"))?;
        remaining -= fill;
        worst = price;
        if remaining == U256::ZERO {
            break;
        }
    }
    let observed = quantity - remaining;
    ensure!(
        observed > U256::ZERO,
        "Predict market reference price unavailable"
    );
    // 盘口只决定价格边界；保留请求数量，由撮合时盘口决定 IOC/FOK 结果。
    let base = worst
        .checked_mul(quantity)
        .ok_or_else(|| anyhow::anyhow!("Predict book collateral overflow"))?
        / precision;
    let factor = if side == OrderSide::Buy {
        10_000 + u64::from(slippage_bps)
    } else {
        10_000 - u64::from(slippage_bps)
    };
    let collateral = base
        .checked_mul(U256::from(factor))
        .ok_or_else(|| anyhow::anyhow!("Predict slippage amount overflow"))?
        / U256::from(10_000);
    let collateral = if side == OrderSide::Buy {
        collateral.min(quantity)
    } else {
        collateral
    };
    ensure!(
        collateral > U256::ZERO,
        "Predict market signed amount is zero"
    );
    Ok(OrderAmounts {
        maker_amount: if side == OrderSide::Buy {
            collateral
        } else {
            quantity
        },
        taker_amount: if side == OrderSide::Buy {
            quantity
        } else {
            collateral
        },
        price_per_share: weighted / observed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_auth_matches_official_sdk_without_double_hashing() {
        let signer = EoaSigner::new(&format!("0x{:064x}", 1), ADDRESS).unwrap();
        let deposit = "0x1111111111111111111111111111111111111111"
            .parse()
            .unwrap();
        let message = "Please sign this message to log in. fixture";
        // SDK 1.3.8 signPredictAccountMessage，合成私钥 1，无网络。
        for (chain, expected) in [
            (
                56,
                "0x01845adb2c711129d4f3966735ed98a9f09fc4ce5711f06e9cbc9e7b27492d26faaa15c2dfa7f8acdb7cb5c9c1d115d867d86e0b0028d8694c750df3cac22262f045fff14b563b51405ea8812c110514964c2e00061b",
            ),
            (
                97,
                "0x01845adb2c711129d4f3966735ed98a9f09fc4ce579b693e16ed0a15053e866b19f16a34bf851cd800a659b4f099c1a1cbba6b2d806a235533e50824b78d0b13aa203691720c8baf23b52d132067b7de594caf74b71b",
            ),
        ] {
            assert_eq!(
                signer
                    .sign_account_auth_message(message, chain, deposit)
                    .unwrap(),
                expected
            );
        }
        assert!(
            signer
                .sign_account_auth_message("arbitrary", 56, deposit)
                .is_err()
        );
        assert!(
            signer
                .sign_account_auth_message(message, 1, deposit)
                .is_err()
        );
        assert!(
            signer
                .sign_account_auth_message(message, 56, signer.address())
                .is_err()
        );
    }

    #[test]
    fn predict_account_wrap_matches_official_sdk_and_checks_identity() {
        let signer = EoaSigner::new(&format!("0x{:064x}", 1), ADDRESS).unwrap();
        let deposit = Address::from_str("0x1111111111111111111111111111111111111111").unwrap();
        let hash = B256::from_str(&format!("0x{}", "ab".repeat(32))).unwrap();
        for (chain, signature) in [
            (
                56,
                "0x01845adb2c711129d4f3966735ed98a9f09fc4ce577c4d4b078fe3285c5c8d529c2d8875fe84faaa2d30b4f6fdc1f39f096dfbe6bb5a11a0134cf56ae0466273534f72e871b72a341f52ed2f55e738334b99fa1fa51b",
            ),
            (
                97,
                "0x01845adb2c711129d4f3966735ed98a9f09fc4ce579761725c9d9b5fd454270171513650b27c5720c323f76532c9a833230817ca416ac7e0636b14dd3317d3dccd59e3cbbe6e065598c10e3f4524d0a38dd0b752301c",
            ),
        ] {
            assert_eq!(
                signer.account_signature(chain, deposit, hash).unwrap(),
                signature
            );
        }
        let mut prepared = market()
            .build_order(&intent(), deposit, U256::from(1), U256::ZERO, NOW, None, 0)
            .unwrap();
        let signed = signer
            .sign_predict_account(&prepared, deposit, signer.address())
            .unwrap();
        assert_eq!(
            signed.payload()["data"]["order"]["maker"],
            deposit.to_string()
        );
        assert_eq!(
            signed.payload()["data"]["order"]["signer"],
            deposit.to_string()
        );
        assert!(signer.sign(&prepared).is_err());
        assert!(
            signer
                .sign_predict_account(&prepared, Address::ZERO, signer.address())
                .is_err()
        );
        assert!(
            signer
                .sign_predict_account(&prepared, deposit, Address::ZERO)
                .is_err()
        );
        assert!(EoaSigner::new(&format!("0x{:064x}", 2), ADDRESS).is_err());
        prepared.chain_id = 97;
        assert!(
            signer
                .sign_predict_account(&prepared, deposit, signer.address())
                .is_err()
        );
    }

    #[test]
    fn approval_transaction_matches_ethers_sdk_vector() {
        let signer = EoaSigner::new(
            &format!("0x{:064x}", 1),
            "0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf",
        )
        .unwrap();
        let tx = signer
            .sign_transaction(
                97,
                4,
                3_000_000_000,
                60_000,
                Address::from_str("0xB32171ecD878607FFc4F8FC0bCcE6852BB3149E0").unwrap(),
                alloy_primitives::hex::decode("095ea7b3").unwrap(),
            )
            .unwrap();
        // ethers 6.15.0，合成私钥 1；只验证编码和签名，不广播。
        assert_eq!(
            tx.hash.to_string(),
            "0x30e69d72571ec5110883725629e3d2bb1822c8081065ef069a6b5463b7bc6189"
        );
    }

    const ADDRESS: &str = "0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf";
    const NOW: i64 = 1_800_000_000_000_000_000;

    fn metadata() -> Value {
        serde_json::json!({
            "id":123,"tradingStatus":"OPEN","feeRateBps":200,"isNegRisk":false,"isYieldBearing":false,"decimalPrecision":3,
            "outcomes":[{"indexSet":1,"onChainId":"123"},{"indexSet":2,"onChainId":"456"}]
        })
    }

    #[test]
    fn minimum_buy_value_is_checked_on_integer_collateral() {
        let mut i = intent();
        i.quantity = 5.;
        let build = |i: &TradeIntent| {
            market().build_order(i, Address::ZERO, U256::from(1), U256::ZERO, NOW, None, 0)
        };
        for post_only in [false, true] {
            i.post_only = post_only;
            i.limit_price = Some(0.199);
            assert_eq!(
                build(&i).err().unwrap().to_string(),
                "create_order_min_order_value_not_met"
            );
            i.limit_price = Some(0.20);
            assert_eq!(build(&i).unwrap().order.makerAmount, wei("1").unwrap());
        }
        i.side = OrderSide::Sell;
        i.limit_price = Some(0.15);
        assert!(build(&i).is_ok());
    }

    #[test]
    fn short_market_lifetime_does_not_shorten_signature_or_extend_an_explicit_deadline() {
        let mut i = intent();
        i.post_only = true;
        let mut m = market();
        let now = NOW + 900_000_000;
        let build = |m: &ExecutionMarket, i: &TradeIntent| {
            m.build_order(i, Address::ZERO, U256::from(1), U256::ZERO, now, None, 0)
        };
        for seconds in [1, 60, 119, 120, 121, 180] {
            m.expiry_ns = NOW + seconds * 1_000_000_000;
            let p = build(&m, &i).unwrap();
            assert_eq!(
                p.order.expiration,
                U256::from(NOW / 1_000_000_000 + seconds.max(126))
            );
        }
        m.expiry_ns = i64::MAX;
        assert_eq!(
            build(&m, &i).unwrap().order.expiration,
            U256::from(4_102_444_800u64)
        );
        i.time_in_force = TimeInForce::Gtd;
        i.valid_until_ns = Some(NOW + 120_000_000_000);
        assert_eq!(
            build(&m, &i).err().unwrap().to_string(),
            "create_order_expiry_too_soon"
        );
        i.valid_until_ns = Some(NOW + 150_000_000_000);
        assert_eq!(
            build(&m, &i).unwrap().order.expiration,
            U256::from(NOW / 1_000_000_000 + 150)
        );
        m.expiry_ns = now;
        assert!(build(&m, &i).is_err());
    }

    #[test]
    fn rest_policy_and_integer_expiry_match_official_contract() {
        let signer = EoaSigner::new(&format!("{:064x}", 1), ADDRESS).unwrap();
        let mut i = intent();
        i.post_only = true;
        let p = market()
            .build_order(
                &i,
                signer.address(),
                U256::from(1),
                U256::ZERO,
                NOW,
                None,
                0,
            )
            .unwrap();
        let body = signer.sign(&p).unwrap().payload();
        assert_eq!(body["data"]["strategy"], "LIMIT");
        assert_eq!(body["data"]["isPostOnly"], true);
        assert!(body["data"].get("isFillOrKill").is_none());
        assert!(body["data"]["order"]["expiration"].is_u64());
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/predict/execution-openapi.json"
        ))
        .unwrap();
        for field in schema["components"]["schemas"]["CreateOrderData"]["required"]
            .as_array()
            .unwrap()
        {
            assert!(body["data"].get(field.as_str().unwrap()).is_some());
        }
        i.time_in_force = TimeInForce::Ioc;
        assert!(
            market()
                .build_order(
                    &i,
                    signer.address(),
                    U256::from(1),
                    U256::ZERO,
                    NOW,
                    None,
                    0
                )
                .is_err()
        );
        i.time_in_force = TimeInForce::Fok;
        assert!(OrderPolicy::for_intent(&i, 0).is_err());
        i.post_only = false;
        assert!(OrderPolicy::for_intent(&i, 0).is_err());
        i.order_kind = OrderKind::Market;
        i.limit_price = None;
        assert!(OrderPolicy::for_intent(&i, 0).unwrap().fill_or_kill);
        assert!(
            signer
                .sign_auth_message("untrusted arbitrary message")
                .is_err()
        );
    }
    fn market() -> ExecutionMarket {
        ExecutionMarket::from_response(
            &metadata(),
            123,
            56,
            ["yes".into(), "no".into()],
            NOW,
            NOW + 60_000_000_000,
        )
        .unwrap()
    }
    fn intent() -> TradeIntent {
        serde_json::from_value(serde_json::json!({
            "market_id":"123","instrument_id":"yes","outcome":"YES","side":"BUY","order_kind":"LIMIT","time_in_force":"GTC",
            "quantity":10.0,"quantity_unit":"BASE","limit_price":0.4,"post_only":false,"position_effect":"OPEN_OR_INCREASE",
            "valid_until_ns":null,"reason":"fixture"
        })).unwrap()
    }

    #[test]
    fn eip712_all_network_contract_hashes_match_official_sdk_and_recover_eoa() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/predict/sdk-order-hashes.json"
        ))
        .unwrap();
        let key = format!("{:064x}", 1);
        let signer = EoaSigner::new(&key, ADDRESS).unwrap();
        let previous = alloy::signers::local::PrivateKeySigner::from_str(&key).unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let chain = row["chainId"].as_u64().unwrap();
            let prepared = PreparedOrder {
                order: Order {
                    salt: U256::from(123),
                    maker: signer.address(),
                    signer: signer.address(),
                    taker: Address::ZERO,
                    tokenId: U256::from(123),
                    makerAmount: wei("4").unwrap(),
                    takerAmount: wei("10").unwrap(),
                    expiration: U256::from(4_102_444_800_u64),
                    nonce: U256::ZERO,
                    feeRateBps: U256::from(200),
                    side: 0,
                    signatureType: 0,
                },
                chain_id: chain,
                exchange: exchange(
                    chain,
                    row["isNegRisk"].as_bool().unwrap(),
                    row["isYieldBearing"].as_bool().unwrap(),
                )
                .unwrap(),
                price_per_share: wei("0.4").unwrap(),
                policy: OrderPolicy::for_intent(&intent(), 0).unwrap(),
            };
            assert_eq!(prepared.hash().to_string(), row["hash"].as_str().unwrap());
            let signed = signer.sign(&prepared).unwrap();
            assert_eq!(
                signed.signature,
                previous
                    .sign_hash_sync(&prepared.hash())
                    .unwrap()
                    .to_string()
            );
            let debug = format!("{signed:?}");
            assert!(!debug.contains(&signed.signature));
            assert_eq!(signed.payload()["data"]["order"]["hash"], row["hash"]);
        }
        assert!(
            EoaSigner::new(
                &format!("{:064x}", 1),
                "0x0000000000000000000000000000000000000001"
            )
            .is_err()
        );
        assert!(EoaSigner::new(&"0".repeat(64), ADDRESS).is_err());
    }

    #[test]
    fn signing_rejects_maker_and_cross_network_exchange() {
        let signer = EoaSigner::new(&format!("{:064x}", 1), ADDRESS).unwrap();
        let mut prepared = market()
            .build_order(
                &intent(),
                signer.address(),
                U256::from(1),
                U256::ZERO,
                NOW,
                None,
                0,
            )
            .unwrap();
        prepared.exchange = exchange(97, false, false).unwrap();
        assert!(signer.sign(&prepared).is_err());
        prepared.exchange = exchange(56, false, false).unwrap();
        prepared.order.maker = Address::ZERO;
        assert!(signer.sign(&prepared).is_err());
    }

    #[test]
    fn metadata_missing_expired_mismatched_or_ambiguous_outcomes_is_rejected() {
        for field in [
            "feeRateBps",
            "isNegRisk",
            "isYieldBearing",
            "decimalPrecision",
            "outcomes",
        ] {
            let mut m = metadata();
            m.as_object_mut().unwrap().remove(field);
            assert!(
                ExecutionMarket::from_response(
                    &m,
                    123,
                    56,
                    ["yes".into(), "no".into()],
                    NOW,
                    NOW + 10
                )
                .is_err()
            );
        }
        assert!(
            ExecutionMarket::from_response(
                &metadata(),
                999,
                56,
                ["yes".into(), "no".into()],
                NOW,
                NOW + 10
            )
            .is_err()
        );
        assert!(market().validate("123", 97, NOW).is_err());
        assert!(market().validate("123", 56, NOW + 31_000_000_000).is_ok());
        assert!(market().validate("123", 56, NOW + 60_000_000_000).is_err());
        let mut long = market();
        long.expiry_ns = NOW + 3_600_000_000_000;
        let boundary = NOW + 1_800_000_000_000;
        assert!(long.validate("123", 56, boundary).is_ok());
        assert!(long.validate("123", 56, boundary + 1).is_err());
        assert!(market().validate("123", 56, NOW - 1).is_err());
        let mut m = metadata();
        m["outcomes"][1]["indexSet"] = 1.into();
        assert!(
            ExecutionMarket::from_response(&m, 123, 56, ["yes".into(), "no".into()], NOW, NOW + 10)
                .is_err()
        );
    }

    #[test]
    fn sdk_limit_amounts_and_strict_intent_mapping_preserve_side_and_precision() {
        for side in [OrderSide::Buy, OrderSide::Sell] {
            let amounts = limit_amounts(side, wei("0.4").unwrap(), wei("10").unwrap()).unwrap();
            assert_eq!(
                (amounts.maker_amount, amounts.taker_amount),
                if side == OrderSide::Buy {
                    (wei("4").unwrap(), wei("10").unwrap())
                } else {
                    (wei("10").unwrap(), wei("4").unwrap())
                }
            );
        }
        let truncated = limit_amounts(
            OrderSide::Buy,
            wei("0.12345").unwrap(),
            wei("123.45678").unwrap(),
        )
        .unwrap();
        assert_eq!(truncated.price_per_share, wei("0.123").unwrap());
        assert_eq!(truncated.taker_amount, wei("123.45").unwrap());
        assert_eq!(truncated.maker_amount, wei("15.18435").unwrap());
        let mut i = intent();
        let m = market();
        let wallet = Address::from_str(ADDRESS).unwrap();
        let p = m
            .build_order(&i, wallet, U256::from(123), U256::ZERO, NOW, None, 0)
            .unwrap();
        assert_eq!(p.order.tokenId, U256::from(123));
        i.instrument_id = "no".into();
        assert!(
            m.build_order(&i, wallet, U256::from(123), U256::ZERO, NOW, None, 0)
                .is_err()
        );
        i = intent();
        i.quantity = 123.45678;
        assert!(
            m.build_order(&i, wallet, U256::from(123), U256::ZERO, NOW, None, 0)
                .is_err()
        );
    }

    #[test]
    fn capped_market_buy_signs_quantity_at_ceiling_without_extra_slippage() {
        let signer = EoaSigner::new(&format!("{:064x}", 1), ADDRESS).unwrap();
        let mut i = intent();
        i.order_kind = OrderKind::Market;
        i.time_in_force = TimeInForce::Ioc;
        i.limit_price = Some(0.98);
        let build = |i: &TradeIntent| {
            market().build_order(
                i,
                signer.address(),
                U256::from(1),
                U256::ZERO,
                NOW,
                None,
                250,
            )
        };
        let order = build(&i).unwrap();
        assert_eq!(order.order.makerAmount, wei("9.8").unwrap());
        assert_eq!(order.order.takerAmount, wei("10").unwrap());
        let data = signer.sign(&order).unwrap().payload()["data"].clone();
        assert_eq!(data["strategy"], "MARKET");
        assert_eq!(data["pricePerShare"], wei("0.98").unwrap().to_string());
        assert_eq!(data["slippageBps"], "0");
        assert_eq!(data["isFillOrKill"], false);
        assert_eq!(data["isMinAmountOut"], false);
        i.limit_price = Some(0.9815);
        assert!(build(&i).is_err());
        i.limit_price = Some(0.98);
        i.quantity = 1.;
        assert!(build(&i).is_err());
        i.quantity = 10.;
        i.time_in_force = TimeInForce::Fok;
        assert!(build(&i).is_err());
        i.time_in_force = TimeInForce::Ioc;
        i.side = OrderSide::Sell;
        assert!(build(&i).is_err());
    }

    #[test]
    fn market_slippage_preserves_requested_size_on_thin_books_and_bounds_amounts() {
        let book = MarketBook {
            market_id: 123,
            chain_id: 56,
            timestamp_ns: NOW,
            source_update_ns: NOW,
            asks: vec![(wei("0.4").unwrap(), wei("0.1").unwrap())],
            bids: vec![(wei("0.35").unwrap(), wei("0.1").unwrap())],
        };
        for (side, maker, taker) in [
            (OrderSide::Buy, "4.04", "10"),
            (OrderSide::Sell, "10", "3.465"),
        ] {
            let amounts = market_amounts(side, wei("10").unwrap(), &book, 100).unwrap();
            assert_eq!(amounts.maker_amount, wei(maker).unwrap());
            assert_eq!(amounts.taker_amount, wei(taker).unwrap());
            assert!(market_amounts(side, wei("10").unwrap(), &book, 10_001).is_err());
            let mut empty = book.clone();
            empty.asks.clear();
            empty.bids.clear();
            assert!(market_amounts(side, wei("10").unwrap(), &empty, 100).is_err());
            let mut unsorted = book.clone();
            unsorted
                .asks
                .push((wei("0.3").unwrap(), wei("10").unwrap()));
            unsorted
                .bids
                .push((wei("0.5").unwrap(), wei("10").unwrap()));
            assert!(market_amounts(side, wei("10").unwrap(), &unsorted, 100).is_err());
        }
        let buy = market_amounts(OrderSide::Buy, wei("10").unwrap(), &book, 10_000).unwrap();
        assert_eq!(buy.maker_amount, wei("8").unwrap());
        let mut high = book;
        high.asks[0].0 = wei("0.9").unwrap();
        assert_eq!(
            market_amounts(OrderSide::Buy, wei("10").unwrap(), &high, 10_000)
                .unwrap()
                .maker_amount,
            wei("10").unwrap()
        );
        assert!(market_amounts(OrderSide::Sell, wei("10").unwrap(), &high, 10_000).is_err());
        let signer = EoaSigner::new(&format!("{:064x}", 1), ADDRESS).unwrap();
        for tif in [TimeInForce::Ioc, TimeInForce::Fok] {
            let mut i = intent();
            i.order_kind = OrderKind::Market;
            i.time_in_force = tif;
            i.limit_price = None;
            let prepared = market()
                .build_order(
                    &i,
                    signer.address(),
                    U256::from(1),
                    U256::ZERO,
                    NOW,
                    Some(&high),
                    100,
                )
                .unwrap();
            let payload = signer.sign(&prepared).unwrap().payload();
            assert_eq!(payload["data"]["slippageBps"], "100");
            assert_eq!(prepared.order.takerAmount, wei("10").unwrap());
            assert_eq!(prepared.order.makerAmount, wei("9.09").unwrap());
        }
    }

    #[test]
    fn market_ioc_fok_payloads_preserve_signed_quantity_and_side() {
        let signer = EoaSigner::new(&format!("{:064x}", 1), ADDRESS).unwrap();
        let book = MarketBook {
            market_id: 123,
            chain_id: 56,
            timestamp_ns: NOW,
            source_update_ns: NOW,
            asks: vec![(wei("0.4").unwrap(), wei("10").unwrap())],
            bids: vec![(wei("0.35").unwrap(), wei("10").unwrap())],
        };
        for side in [OrderSide::Buy, OrderSide::Sell] {
            for tif in [TimeInForce::Ioc, TimeInForce::Fok] {
                let mut i = intent();
                i.order_kind = OrderKind::Market;
                i.side = side;
                i.time_in_force = tif;
                i.limit_price = None;
                let build = |i: &TradeIntent, book: Option<&MarketBook>| {
                    market().build_order(
                        i,
                        signer.address(),
                        U256::from(1),
                        U256::ZERO,
                        NOW,
                        book,
                        0,
                    )
                };
                let p = build(&i, Some(&book)).unwrap();
                assert_eq!(
                    if side == OrderSide::Buy {
                        p.order.takerAmount
                    } else {
                        p.order.makerAmount
                    },
                    wei("10").unwrap()
                );
                let data = signer.sign(&p).unwrap().payload()["data"].clone();
                assert_eq!(data["strategy"], "MARKET");
                assert_eq!(data["isFillOrKill"], tif == TimeInForce::Fok);
                assert!(data.get("isPostOnly").is_none());
                assert_eq!(data["slippageBps"], "0");
                assert_eq!(data["isMinAmountOut"], false);
                assert!(build(&i, None).is_err());
                let mut stale = book.clone();
                stale.timestamp_ns = NOW - 1_000_000_001;
                assert!(build(&i, Some(&stale)).is_err());
                i.quantity = 11.;
                let thin = build(&i, Some(&book)).unwrap();
                assert_eq!(
                    if side == OrderSide::Buy {
                        thin.order.takerAmount
                    } else {
                        thin.order.makerAmount
                    },
                    wei("11").unwrap()
                );
            }
        }
    }

    #[test]
    fn post_only_supports_resting_expiry_and_matching_disabled_only() {
        let signer = EoaSigner::new(&format!("{:064x}", 1), ADDRESS).unwrap();
        for status in ["OPEN", "MATCHING_NOT_ENABLED"] {
            let mut metadata = metadata();
            metadata["tradingStatus"] = status.into();
            let m = ExecutionMarket::from_response(
                &metadata,
                123,
                56,
                ["yes".into(), "no".into()],
                NOW,
                NOW + 600_000_000_000,
            )
            .unwrap();
            for tif in [TimeInForce::Gtc, TimeInForce::Gtd] {
                let mut i = intent();
                i.time_in_force = tif;
                i.post_only = true;
                i.valid_until_ns = (tif == TimeInForce::Gtd).then_some(NOW + 180_000_000_000);
                let build = |i: &TradeIntent| {
                    m.build_order(i, signer.address(), U256::from(1), U256::ZERO, NOW, None, 0)
                };
                let data = signer.sign(&build(&i).unwrap()).unwrap().payload()["data"].clone();
                assert_eq!(data["strategy"], "LIMIT");
                assert_eq!(data["isPostOnly"], true);
                assert!(data.get("isFillOrKill").is_none());
                assert!(data.get("slippageBps").is_none());
                if tif == TimeInForce::Gtd {
                    assert_eq!(
                        data["order"]["expiration"],
                        (NOW + 180_000_000_000) / 1_000_000_000
                    );
                    i.valid_until_ns = None;
                    assert!(build(&i).is_err());
                    i.valid_until_ns = Some(NOW + 180_000_000_000);
                }
                i.post_only = false;
                assert_eq!(build(&i).is_ok(), status == "OPEN");
            }
            if status == "MATCHING_NOT_ENABLED" {
                let mut i = intent();
                i.order_kind = OrderKind::Market;
                i.limit_price = None;
                i.time_in_force = TimeInForce::Ioc;
                let error = m
                    .build_order(
                        &i,
                        signer.address(),
                        U256::from(1),
                        U256::ZERO,
                        NOW,
                        None,
                        0,
                    )
                    .err()
                    .unwrap();
                assert!(error.to_string().contains("matching-disabled"));
            }
            metadata["tradingStatus"] = "CLOSED".into();
            assert!(
                ExecutionMarket::from_response(
                    &metadata,
                    123,
                    56,
                    ["yes".into(), "no".into()],
                    NOW,
                    NOW + 600_000_000_000,
                )
                .is_err()
            );
        }
    }

    #[test]
    fn market_amounts_cover_depth_and_do_not_guess_missing_or_unsorted_book() {
        let mut book = MarketBook {
            market_id: 123,
            chain_id: 56,
            timestamp_ns: NOW,
            source_update_ns: NOW - 60_000_000_000,
            asks: vec![
                (wei("0.4").unwrap(), wei("5").unwrap()),
                (wei("0.45").unwrap(), wei("5").unwrap()),
            ],
            bids: vec![
                (wei("0.35").unwrap(), wei("5").unwrap()),
                (wei("0.3").unwrap(), wei("5").unwrap()),
            ],
        };
        let buy = market_amounts(OrderSide::Buy, wei("10").unwrap(), &book, 0).unwrap();
        assert_eq!(buy.maker_amount, wei("4.5").unwrap());
        assert_eq!(buy.price_per_share, wei("0.425").unwrap());
        let sell = market_amounts(OrderSide::Sell, wei("10").unwrap(), &book, 0).unwrap();
        assert_eq!(sell.taker_amount, wei("3").unwrap());
        let thin = market_amounts(OrderSide::Buy, wei("11").unwrap(), &book, 0).unwrap();
        assert_eq!(thin.taker_amount, wei("11").unwrap());
        assert_eq!(thin.maker_amount, wei("4.95").unwrap());
        assert_eq!(thin.price_per_share, wei("0.425").unwrap());
        let mut i = intent();
        i.order_kind = OrderKind::Market;
        i.time_in_force = TimeInForce::Fok;
        i.limit_price = None;
        assert!(
            market()
                .build_order(
                    &i,
                    Address::from_str(ADDRESS).unwrap(),
                    U256::from(1),
                    U256::ZERO,
                    NOW,
                    Some(&book),
                    0,
                )
                .is_ok()
        );
        book.timestamp_ns = NOW - 1_000_000_001;
        assert!(
            market()
                .build_order(
                    &i,
                    Address::from_str(ADDRESS).unwrap(),
                    U256::from(1),
                    U256::ZERO,
                    NOW,
                    Some(&book),
                    0,
                )
                .is_err()
        );
        assert!(
            market()
                .build_order(
                    &i,
                    Address::from_str(ADDRESS).unwrap(),
                    U256::from(1),
                    U256::ZERO,
                    NOW,
                    None,
                    0,
                )
                .is_err()
        );
    }
}
