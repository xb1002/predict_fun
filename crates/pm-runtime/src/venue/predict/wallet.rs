use super::{
    execution_config::{PredictExecutionConfig, PredictExecutionSecrets, PredictWalletMode},
    execution_state::PredictExecutionState,
    rpc::PredictRpc,
};
use alloy_primitives::{Address, U256};
use anyhow::{Result, ensure};
use pm_nautilus::venue::predict::{
    chain::Approval,
    orders::{EoaSigner, PreparedOrder, SignedOrder},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub struct WalletExecution {
    signer: EoaSigner,
    chain_id: u64,
    account: AccountMode,
    approvals: std::sync::Mutex<Vec<ApprovalProof>>,
}

struct ApprovalProof {
    step: Approval,
    capacity: U256,
    confirmed: BTreeMap<String, U256>,
}

fn permission_usage(
    state: &PredictExecutionState,
    step: &Approval,
) -> Result<(BTreeMap<String, U256>, U256)> {
    use super::account::{integer, terminal};
    let mut confirmed = BTreeMap::new();
    let mut reserved = U256::ZERO;
    if step.erc1155 {
        return Ok((confirmed, reserved));
    }
    let now = pm_market_data::time::now_ns();
    for r in state.permission_records() {
        let Some(d) = &r.details else { continue };
        if d.intent.side != pm_contracts::OrderSide::Buy
            || (!d.approval_scope.is_empty() && !d.approval_scope.contains(step))
        {
            continue;
        }
        let mut consumed = U256::ZERO;
        for e in d.settlements.values() {
            let value = e.fact.as_ref().map_or(U256::ZERO, |f| f.value);
            match e.phase {
                super::settlement::Phase::Confirmed => {
                    consumed = consumed
                        .checked_add(super::account::settlement_cash(d.intent.side, e)?)
                        .ok_or_else(|| anyhow::anyhow!("Predict permission consumption overflow"))?
                }
                super::settlement::Phase::Provisional => {
                    reserved = reserved
                        .checked_add(value)
                        .ok_or_else(|| anyhow::anyhow!("Predict permission reservation overflow"))?
                }
                _ => {}
            }
        }
        if consumed > U256::ZERO {
            confirmed.insert(r.client_order_id.clone(), consumed);
        }
        if !terminal(r.status) || r.holds_remainder(now) || d.needs_verification(state.session_id) {
            let total = integer(&d.taker_amount)?;
            let remaining = total
                .checked_sub(integer(&d.filled_wei)?)
                .ok_or_else(|| anyhow::anyhow!("Predict permission gross overflow"))?;
            let risk = integer(&d.maker_amount)?
                .checked_mul(remaining)
                .and_then(|v| v.checked_add(total - U256::from(1)))
                .ok_or_else(|| anyhow::anyhow!("Predict permission risk overflow"))?
                / total;
            reserved = reserved
                .checked_add(risk)
                .ok_or_else(|| anyhow::anyhow!("Predict permission reservation overflow"))?;
        }
    }
    Ok((confirmed, reserved))
}

impl ApprovalProof {
    fn remaining(&self, state: &PredictExecutionState) -> Result<U256> {
        if self.capacity == U256::MAX {
            return Ok(U256::MAX);
        }
        let (confirmed, reserved) = permission_usage(state, &self.step)?;
        self.remaining_after(&confirmed, reserved)
    }

    fn remaining_after(&self, confirmed: &BTreeMap<String, U256>, mut used: U256) -> Result<U256> {
        if self.capacity == U256::MAX {
            return Ok(U256::MAX);
        }
        for (id, amount) in confirmed {
            used = used
                .checked_add(
                    amount.saturating_sub(self.confirmed.get(id).copied().unwrap_or_default()),
                )
                .ok_or_else(|| anyhow::anyhow!("Predict permission usage overflow"))?;
        }
        Ok(self.capacity.saturating_sub(used))
    }

    fn refreshed(
        state: &PredictExecutionState,
        step: &Approval,
        observed: U256,
        previous: Option<&Self>,
    ) -> Result<(Self, U256)> {
        let (confirmed, reserved) = permission_usage(state, step)?;
        let mut capacity = observed;
        if let Some(old) = previous {
            // 未证明旧消耗已覆盖时，重复 RPC 不得重新授予同一笔有限额度。
            capacity = capacity.min(
                old.remaining_after(&confirmed, reserved)?
                    .saturating_add(reserved)
                    .saturating_add(observed.saturating_sub(old.capacity)),
            );
        }
        let remaining = if capacity == U256::MAX {
            capacity
        } else {
            capacity.saturating_sub(reserved)
        };
        Ok((
            Self {
                step: step.clone(),
                capacity,
                confirmed,
            },
            remaining,
        ))
    }
}
enum AccountMode {
    Eoa,
    PredictAccount { deposit: Address },
}

impl WalletExecution {
    pub fn new(config: &PredictExecutionConfig, secrets: &PredictExecutionSecrets) -> Result<Self> {
        let signer = EoaSigner::new(
            &secrets.private_key,
            config
                .wallet_address
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("Predict walletAddress missing"))?,
        )?;
        let chain_id = config
            .chain_id
            .ok_or_else(|| anyhow::anyhow!("Predict chainId missing"))?;
        ensure!(matches!(chain_id, 56 | 97), "Predict wallet chain invalid");
        let account = match secrets.wallet_mode {
            PredictWalletMode::Eoa => AccountMode::Eoa,
            PredictWalletMode::PredictAccount => {
                let deposit: Address = secrets
                    .predict_account
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("Predict Account address missing"))?
                    .parse()?;
                ensure!(
                    deposit != Address::ZERO && deposit != signer.address(),
                    "Predict Account deposit invalid"
                );
                AccountMode::PredictAccount { deposit }
            }
        };
        Ok(Self {
            signer,
            chain_id,
            account,
            approvals: Default::default(),
        })
    }

    pub fn signing_wallet(&self) -> Address {
        self.signer.address()
    }

    pub fn trading_account(&self) -> Address {
        match self.account {
            AccountMode::Eoa => self.signer.address(),
            AccountMode::PredictAccount { deposit } => deposit,
        }
    }

    pub async fn verify(&self, rpc: &PredictRpc) -> Result<()> {
        rpc.verify_chain().await?;
        if let AccountMode::PredictAccount { deposit } = self.account {
            rpc.verify_predict_account(deposit, self.signer.address())
                .await?;
        }
        Ok(())
    }

    pub fn auth_proof(&self, message: &str) -> Result<Value> {
        let signature = match self.account {
            AccountMode::Eoa => self.signer.sign_auth_message(message)?,
            AccountMode::PredictAccount { deposit } => {
                self.signer
                    .sign_account_auth_message(message, self.chain_id, deposit)?
            }
        };
        Ok(
            json!({"signer":self.trading_account().to_checksum(None), "message":message, "signature":signature}),
        )
    }

    pub fn sign_order(&self, order: &PreparedOrder) -> Result<SignedOrder> {
        ensure!(
            order.chain_id == self.chain_id,
            "Predict wallet/order chain mismatch"
        );
        match self.account {
            AccountMode::Eoa => self.signer.sign(order),
            AccountMode::PredictAccount { deposit } => {
                self.signer
                    .sign_predict_account(order, deposit, self.signer.address())
            }
        }
    }

    pub(super) fn permission_snapshot(
        &self,
        state: &PredictExecutionState,
    ) -> Result<
        Vec<(
            pm_nautilus::venue::predict::chain::Approval,
            alloy_primitives::U256,
        )>,
    > {
        self.approvals
            .lock()
            .map_err(|_| anyhow::anyhow!("Predict permission cache unavailable"))?
            .iter()
            .map(|p| Ok((p.step.clone(), p.remaining(state)?)))
            .collect()
    }

    pub(super) fn apply_capacities(
        &self,
        capacities: &[(
            pm_nautilus::venue::predict::chain::Approval,
            alloy_primitives::U256,
        )],
        state: &PredictExecutionState,
    ) -> Result<()> {
        let mut cache = self
            .approvals
            .lock()
            .map_err(|_| anyhow::anyhow!("Predict permission cache unavailable"))?;
        for (step, observed) in capacities {
            let (proof, _) = ApprovalProof::refreshed(
                state,
                step,
                *observed,
                cache.iter().find(|p| &p.step == step),
            )?;
            cache.retain(|p| &p.step != step);
            cache.push(proof);
        }
        Ok(())
    }

    pub(super) fn check_cached(
        &self,
        steps: &[pm_nautilus::venue::predict::chain::Approval],
        required: alloy_primitives::U256,
        state: &PredictExecutionState,
    ) -> Result<()> {
        let cache = self.permission_snapshot(state)?;
        ensure!(
            steps.iter().all(|s| cache
                .iter()
                .any(|(step, amount)| step == s && *amount >= required)),
            "Predict trading account approval missing, insufficient or pending"
        );
        Ok(())
    }

    pub async fn check_approvals(
        &self,
        rpc: &PredictRpc,
        steps: &[pm_nautilus::venue::predict::chain::Approval],
        required: alloy_primitives::U256,
        config: &PredictExecutionConfig,
        state: &mut PredictExecutionState,
    ) -> Result<()> {
        ensure!(
            rpc.chain_id() == self.chain_id,
            "Predict permission chain mismatch"
        );
        if matches!(self.account, AccountMode::PredictAccount { .. }) {
            ensure!(
                !config.allow_approval_transactions,
                "Predict Account automatic approval unsupported; use official account permissions and set allowApprovalTransactions=false"
            );
        }
        for step in steps {
            let cached = {
                let cache = self
                    .approvals
                    .lock()
                    .map_err(|_| anyhow::anyhow!("Predict permission cache unavailable"))?;
                cache
                    .iter()
                    .find(|p| &p.step == step)
                    .map(|p| p.remaining(state))
                    .transpose()?
                    .is_some_and(|remaining| remaining >= required)
            };
            if cached {
                continue;
            }
            let capacity = rpc.approval_capacity(step, self.trading_account()).await?;
            let (proof, remaining) = {
                let cache = self
                    .approvals
                    .lock()
                    .map_err(|_| anyhow::anyhow!("Predict permission cache unavailable"))?;
                ApprovalProof::refreshed(
                    state,
                    step,
                    capacity,
                    cache.iter().find(|p| &p.step == step),
                )?
            };
            if remaining < required {
                if matches!(self.account, AccountMode::Eoa)
                    && config.allow_approval_transactions
                    && !config.dry_run
                {
                    rpc.approve(step, required, &self.signer, config, state)
                        .await?;
                }
                anyhow::bail!(
                    "Predict trading account approval missing, insufficient or pending; prepare account permissions before submission"
                );
            }
            let mut cache = self
                .approvals
                .lock()
                .map_err(|_| anyhow::anyhow!("Predict permission cache unavailable"))?;
            cache.retain(|p| &p.step != step);
            cache.push(proof);
        }
        Ok(())
    }

    pub(super) fn can_auto_approve(&self) -> bool {
        matches!(self.account, AccountMode::Eoa)
    }

    pub(super) fn sign_approval(
        &self,
        step: &pm_nautilus::venue::predict::chain::Approval,
        required: alloy_primitives::U256,
        parameters: (u64, u128, u64),
    ) -> Result<pm_nautilus::venue::predict::orders::SignedTransaction> {
        ensure!(
            self.can_auto_approve(),
            "Predict Account automatic approval unsupported"
        );
        self.signer.sign_transaction(
            self.chain_id,
            parameters.0,
            parameters.1,
            parameters.2,
            step.token,
            step.write_data(required),
        )
    }

    #[cfg(test)]
    pub(crate) fn invalidate_approvals(&self) -> Result<()> {
        self.approvals
            .lock()
            .map_err(|_| anyhow::anyhow!("Predict permission cache unavailable"))?
            .clear();
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use axum::{Json, Router, routing::post};

    const SIGNER: &str = "0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf";
    const DEPOSIT: &str = "0x1111111111111111111111111111111111111111";

    pub(crate) fn wallet(account: bool) -> WalletExecution {
        WalletExecution {
            approvals: Default::default(),
            signer: EoaSigner::new(&format!("0x{:064x}", 1), SIGNER).unwrap(),
            chain_id: 56,
            account: if account {
                AccountMode::PredictAccount {
                    deposit: DEPOSIT.parse().unwrap(),
                }
            } else {
                AccountMode::Eoa
            },
        }
    }

    #[tokio::test]
    async fn modes_validate_identity_without_fallback() {
        for (chain, code, owner, valid) in [
            ("0x38", "0x01", SIGNER, true),
            ("0x61", "0x01", SIGNER, false),
            ("0x38", "0x", SIGNER, false),
            ("0x38", "0x01", DEPOSIT, false),
        ] {
            let app = Router::new().route(
                "/",
                post(move |Json(v): Json<Value>| async move {
                    let result = match v["method"].as_str().unwrap() {
                        "eth_chainId" => json!(chain),
                        "eth_getCode" => {
                            assert_eq!(
                                v["params"][0].as_str().unwrap().to_lowercase(),
                                DEPOSIT.to_lowercase()
                            );
                            json!(code)
                        }
                        "eth_call" => json!(format!("0x{:0>64}", owner.trim_start_matches("0x"))),
                        _ => panic!("identity verification must not transact"),
                    };
                    Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let rpc = PredictRpc::mock(format!("http://{}", listener.local_addr().unwrap()), 56);
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let account = wallet(true);
            assert_eq!(account.verify(&rpc).await.is_ok(), valid);
            assert_eq!(
                account.trading_account().to_string(),
                DEPOSIT.to_lowercase()
            );
            assert_ne!(account.signing_wallet(), account.trading_account());
            server.abort();
        }
        let eoa = wallet(false);
        assert_eq!(eoa.signing_wallet(), eoa.trading_account());
        let message = "Please sign this message to log in. fixture";
        assert_ne!(
            eoa.auth_proof(message).unwrap()["signature"],
            wallet(true).auth_proof(message).unwrap()["signature"]
        );
        assert!(wallet(true).auth_proof("untrusted").is_err());
    }
}
