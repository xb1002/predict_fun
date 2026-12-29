use super::{
    execution_config::{PredictExecutionConfig, PredictExecutionSecrets},
    execution_state::{ChainRecord, PredictExecutionState, TransactionStatus},
};
use alloy_primitives::{Address, B256, U256, hex};
use anyhow::{Context, Result, ensure};
use pm_nautilus::venue::predict::{
    chain::{self, Approval},
    orders::EoaSigner,
};
use serde_json::{Value, json};
use std::{str::FromStr, time::Duration};

#[derive(Clone)]
pub struct PredictRpc {
    client: reqwest::Client,
    url: String,
    chain_id: u64,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct ConfirmedBlock {
    pub number: U256,
    pub hash: B256,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApprovalState {
    Satisfied,
    Missing,
    Unknown,
}

impl PredictRpc {
    pub(crate) fn chain_id(&self) -> u64 {
        self.chain_id
    }

    pub(crate) async fn confirmed_block(&self) -> Result<ConfirmedBlock> {
        let head = number(&self.call("eth_blockNumber", json!([])).await?)?;
        ensure!(head > U256::ZERO, "Predict chain has no confirmed block");
        self.block(head - U256::from(1)).await
    }

    async fn block(&self, height: U256) -> Result<ConfirmedBlock> {
        let value = self
            .call(
                "eth_getBlockByNumber",
                json!([format!("{height:#x}"), false]),
            )
            .await?;
        ensure!(
            number(&value["number"])? == height,
            "Predict block number mismatch"
        );
        let hash = value["hash"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| anyhow::anyhow!("Predict block hash invalid"))?;
        Ok(ConfirmedBlock {
            number: height,
            hash,
        })
    }

    pub(crate) async fn canonical(&self, block: &ConfirmedBlock) -> Result<bool> {
        Ok(self.block(block.number).await?.hash == block.hash)
    }

    pub(crate) async fn included(&self, hash: &str, block: &ConfirmedBlock) -> Result<bool> {
        let receipt = self
            .call("eth_getTransactionReceipt", json!([hash]))
            .await?;
        if receipt.is_null() {
            return Ok(false);
        }
        ensure!(
            receipt["transactionHash"]
                .as_str()
                .is_some_and(|s| s.eq_ignore_ascii_case(hash)),
            "Predict receipt identity mismatch"
        );
        let status = number(&receipt["status"])?;
        ensure!(status <= U256::from(1), "Predict receipt status invalid");
        if status != U256::from(1) {
            return Ok(false);
        }
        let height = number(&receipt["blockNumber"])?;
        if height > block.number {
            return Ok(false);
        }
        let canonical = self.block(height).await?;
        Ok(receipt["blockHash"]
            .as_str()
            .and_then(|s| s.parse::<B256>().ok())
            == Some(canonical.hash))
    }

    async fn call_at(
        &self,
        contract: Address,
        data: Vec<u8>,
        block: &ConfirmedBlock,
    ) -> Result<Vec<u8>> {
        let result = self.call("eth_call", json!([{"to":contract,"data":hex::encode_prefixed(data)}, format!("{:#x}", block.number)])).await?;
        result
            .as_str()
            .and_then(|s| hex::decode(s).ok())
            .context("Predict pinned call encoding invalid")
    }

    async fn uint_at(
        &self,
        contract: Address,
        data: Vec<u8>,
        block: &ConfirmedBlock,
    ) -> Result<U256> {
        let bytes = self.call_at(contract, data, block).await?;
        ensure!(bytes.len() == 32, "Predict pinned uint length invalid");
        Ok(U256::from_be_slice(&bytes))
    }

    pub(crate) async fn collateral_at(
        &self,
        owner: Address,
        block: &ConfirmedBlock,
    ) -> Result<U256> {
        self.uint_at(
            chain::collateral(self.chain_id)?,
            chain::balance_data(owner),
            block,
        )
        .await
    }

    pub(crate) async fn outcomes_at(
        &self,
        contract: Address,
        owner: Address,
        tokens: &[U256],
        block: &ConfirmedBlock,
    ) -> Result<Vec<U256>> {
        if let [token] = tokens {
            return Ok(vec![self.outcome_at(contract, owner, *token, block).await?]);
        }
        // 限制单次调用体积，所有分批仍在同一确认区块读取。
        let mut balances = Vec::with_capacity(tokens.len());
        for ids in tokens.chunks(128) {
            let data = chain::outcome_balances_data(owner, ids);
            let bytes = self.call_at(contract, data, block).await?;
            balances.extend(chain::outcome_balances(&bytes, ids.len())?);
        }
        Ok(balances)
    }

    async fn outcome_at(
        &self,
        contract: Address,
        owner: Address,
        token: U256,
        block: &ConfirmedBlock,
    ) -> Result<U256> {
        let mut data =
            alloy_primitives::keccak256("balanceOf(address,uint256)").as_slice()[..4].to_vec();
        data.extend_from_slice(&[0; 12]);
        data.extend_from_slice(owner.as_slice());
        data.extend_from_slice(&token.to_be_bytes::<32>());
        self.uint_at(contract, data, block).await
    }

    pub(crate) async fn resolved_at(
        &self,
        contract: Address,
        condition: B256,
        block: &ConfirmedBlock,
    ) -> Result<bool> {
        let mut data = alloy_primitives::keccak256("payoutDenominator(bytes32)")[..4].to_vec();
        data.extend_from_slice(condition.as_slice());
        Ok(!self.uint_at(contract, data, block).await?.is_zero())
    }

    pub(crate) async fn zero_payout_at(
        &self,
        contract: Address,
        condition: B256,
        index: u8,
        block: &ConfirmedBlock,
    ) -> Result<bool> {
        // 未结算时分子也是零，必须在同一已确认区块校验分母。
        if !self.resolved_at(contract, condition, block).await? {
            return Ok(false);
        }
        let mut data =
            alloy_primitives::keccak256("payoutNumerators(bytes32,uint256)")[..4].to_vec();
        data.extend_from_slice(condition.as_slice());
        data.extend_from_slice(&U256::from(index).to_be_bytes::<32>());
        Ok(self.uint_at(contract, data, block).await?.is_zero())
    }
    #[cfg(test)]
    pub(crate) fn mock(url: String, chain_id: u64) -> Self {
        Self {
            client: reqwest::Client::new(),
            url,
            chain_id,
        }
    }
    pub fn new(config: &PredictExecutionConfig, secrets: &PredictExecutionSecrets) -> Result<Self> {
        ensure!(config.enabled, "Predict RPC execution disabled");
        config.validate()?;
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|_| anyhow::anyhow!("Predict RPC client failed"))?,
            url: secrets.rpc_url.clone(),
            chain_id: config.chain_id.unwrap_or(match config.network {
                super::execution_config::PredictNetwork::Mainnet => 56,
                super::execution_config::PredictNetwork::Testnet => 97,
            }),
        })
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let response = self
            .client
            .post(&self.url)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .await
            .map_err(super::recovery::transport)?;
        super::recovery::check_status(&response)?;
        ensure!(response.status().is_success(), "Predict RPC HTTP failed");
        let body: Value = response.json().await.map_err(super::recovery::response)?;
        Self::response(method, body)
    }

    fn response(method: &str, mut body: Value) -> Result<Value> {
        ensure!(body["id"] == 1, "Predict RPC response id mismatch");
        if let Some(error) = body.get("error") {
            ensure!(
                body.get("result").is_none(),
                "Predict RPC conflicting response"
            );
            let code = error["code"]
                .as_i64()
                .context("Predict RPC error code missing")?;
            // 仅将只读对账的临时故障交给原有退避流程。绝不自动重播链上交易。
            if matches!(
                method,
                "eth_blockNumber"
                    | "eth_getBlockByNumber"
                    | "eth_getTransactionReceipt"
                    | "eth_call"
            ) && matches!(code, -32603 | -32002 | -32005 | 429)
            {
                tracing::warn!(target: "predict_execution", method, code, "Predict RPC read unavailable");
                return Err(super::recovery::Retryable { retry_after: None }.into());
            }
            anyhow::bail!("Predict RPC {method} failed (code {code})");
        }
        body.get_mut("result")
            .map(Value::take)
            .context("Predict RPC result missing")
    }

    pub async fn verify_chain(&self) -> Result<()> {
        ensure!(
            number(&self.call("eth_chainId", json!([])).await?)? == U256::from(self.chain_id),
            "Predict RPC network mismatch"
        );
        Ok(())
    }

    pub async fn native_balance(&self, owner: Address) -> Result<U256> {
        number(
            &self
                .call("eth_getBalance", json!([owner, "latest"]))
                .await?,
        )
    }

    pub async fn verify_predict_account(
        &self,
        deposit: Address,
        signing_wallet: Address,
    ) -> Result<()> {
        self.verify_chain().await?;
        ensure!(
            deposit != Address::ZERO && deposit != signing_wallet,
            "Predict Account deposit invalid"
        );
        let code = self.call("eth_getCode", json!([deposit, "latest"])).await?;
        let code = code
            .as_str()
            .and_then(|s| hex::decode(s).ok())
            .ok_or_else(|| anyhow::anyhow!("Predict Account code invalid"))?;
        ensure!(!code.is_empty(), "Predict Account deposit is not deployed");
        let data = self
            .contract_call(
                chain::validator(self.chain_id)?,
                chain::validator_owner_data(deposit),
            )
            .await?;
        ensure!(
            chain::validator_owner(&data)? == signing_wallet,
            "Predict Account signing wallet is not validator owner"
        );
        Ok(())
    }

    async fn contract_call(&self, token: Address, data: Vec<u8>) -> Result<Vec<u8>> {
        let result = self
            .call(
                "eth_call",
                json!([{"to":token,"data":hex::encode_prefixed(data)},"latest"]),
            )
            .await?;
        let value = result
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Predict eth_call invalid"))?;
        hex::decode(value).map_err(|_| anyhow::anyhow!("Predict eth_call encoding invalid"))
    }

    pub async fn collateral_balance(&self, owner: Address) -> Result<U256> {
        let bytes = self
            .contract_call(
                chain::collateral(self.chain_id)?,
                chain::balance_data(owner),
            )
            .await?;
        ensure!(bytes.len() == 32, "Predict balance response invalid");
        Ok(U256::from_be_slice(&bytes))
    }

    pub(crate) async fn approval_capacity(&self, step: &Approval, owner: Address) -> Result<U256> {
        let data = self
            .contract_call(step.token, step.read_data(owner))
            .await?;
        ensure!(data.len() == 32, "Predict approval response length invalid");
        if step.erc1155 {
            Ok(if step.satisfied(&data, U256::ZERO)? {
                U256::MAX
            } else {
                U256::ZERO
            })
        } else {
            Ok(U256::from_be_slice(&data))
        }
    }

    pub async fn approval(&self, step: &Approval, owner: Address, required: U256) -> ApprovalState {
        match self
            .contract_call(step.token, step.read_data(owner))
            .await
            .and_then(|data| step.satisfied(&data, required))
        {
            Ok(true) => ApprovalState::Satisfied,
            Ok(false) => ApprovalState::Missing,
            Err(_) => ApprovalState::Unknown,
        }
    }

    pub(super) async fn approval_parameters(
        &self,
        step: &Approval,
        required: U256,
        owner: Address,
    ) -> Result<(u64, u128, u64)> {
        self.verify_chain().await?;
        let nonce = u64::try_from(number(
            &self
                .call("eth_getTransactionCount", json!([owner, "pending"]))
                .await?,
        )?)?;
        let gas_price = u128::try_from(number(&self.call("eth_gasPrice", json!([])).await?)?)?;
        let data = step.write_data(required);
        let estimate = u64::try_from(number(&self.call("eth_estimateGas",
            json!([{"from":owner,"to":step.token,"data":hex::encode_prefixed(&data),"value":"0x0"}])).await?)?)?;
        let gas = estimate
            .checked_mul(12)
            .and_then(|v| v.checked_div(10))
            .context("Predict approval gas overflow")?;
        ensure!(
            self.native_balance(owner).await? >= U256::from(gas) * U256::from(gas_price),
            "Predict insufficient BNB for approval"
        );
        Ok((nonce, gas_price, gas))
    }

    pub(super) async fn send_approval(
        &self,
        hash: B256,
        params: Value,
    ) -> Result<TransactionStatus> {
        let result = self.call("eth_sendRawTransaction", params).await?;
        ensure!(
            result.as_str().and_then(|s| B256::from_str(s).ok()) == Some(hash),
            "Predict approval response hash mismatch"
        );
        Ok(TransactionStatus::Submitted)
    }

    pub async fn approve(
        &self,
        step: &Approval,
        required: U256,
        signer: &EoaSigner,
        config: &PredictExecutionConfig,
        state: &mut PredictExecutionState,
    ) -> Result<TransactionStatus> {
        ensure!(
            config.enabled && !config.dry_run && config.allow_approval_transactions,
            "Predict approval transaction disabled"
        );
        self.verify_chain().await?;
        ensure!(
            !state.transactions().values().any(|r| matches!(
                r.status,
                TransactionStatus::Unknown | TransactionStatus::Submitted
            )),
            "Predict pending approval blocks new transaction"
        );
        let (nonce, gas_price, gas) = self
            .approval_parameters(step, required, signer.address())
            .await?;
        let data = step.write_data(required);
        let signed =
            signer.sign_transaction(self.chain_id, nonce, gas_price, gas, step.token, data)?;
        let mut record = ChainRecord {
            hash: signed.hash.to_string(),
            chain_id: self.chain_id,
            nonce,
            status: TransactionStatus::Unknown,
        };
        state.append_transaction(record.clone())?;
        if let Ok(result) = self
            .call("eth_sendRawTransaction", signed.rpc_params())
            .await
        {
            if result.as_str().and_then(|s| B256::from_str(s).ok()) == Some(signed.hash) {
                record.status = TransactionStatus::Submitted;
            }
        }
        state.append_transaction(record.clone())?;
        Ok(record.status)
    }

    pub async fn transaction_status(&self, hash: &str) -> Result<TransactionStatus> {
        let expected = B256::from_str(hash)
            .map_err(|_| anyhow::anyhow!("Predict transaction hash invalid"))?;
        let receipt = self
            .call("eth_getTransactionReceipt", json!([hash]))
            .await?;
        if receipt.is_null() {
            return Ok(TransactionStatus::Submitted);
        }
        ensure!(
            receipt["transactionHash"]
                .as_str()
                .and_then(|s| B256::from_str(s).ok())
                == Some(expected),
            "Predict receipt hash mismatch"
        );
        let status = number(&receipt["status"])?;
        ensure!(status <= U256::from(1), "Predict receipt status invalid");
        if status == U256::ZERO {
            return Ok(TransactionStatus::Failed);
        }
        let block = number(&receipt["blockNumber"])?;
        let head = number(&self.call("eth_blockNumber", json!([])).await?)?;
        Ok(if head > block {
            TransactionStatus::Confirmed
        } else {
            TransactionStatus::Submitted
        })
    }

    pub async fn reconcile_approvals(&self, state: &mut PredictExecutionState) -> Result<()> {
        self.verify_chain().await?;
        let pending: Vec<_> = state
            .transactions()
            .values()
            .filter(|r| {
                matches!(
                    r.status,
                    TransactionStatus::Unknown | TransactionStatus::Submitted
                )
            })
            .cloned()
            .collect();
        for mut record in pending {
            record.status = self.transaction_status(&record.hash).await?;
            state.append_transaction(record)?;
        }
        Ok(())
    }
}

fn number(value: &Value) -> Result<U256> {
    let text = value
        .as_str()
        .filter(|s| s.starts_with("0x"))
        .ok_or_else(|| anyhow::anyhow!("Predict RPC integer invalid"))?;
    U256::from_str(text).map_err(|_| anyhow::anyhow!("Predict RPC integer invalid"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, routing::post};

    #[tokio::test]
    async fn outcome_batches_pin_one_block_and_discard_partial_results() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let owner = Address::repeat_byte(0x11);
        let contract = Address::repeat_byte(0x22);
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let app = Router::new().route(
            "/",
            post(move |Json(body): Json<Value>| {
                let i = count.fetch_add(1, Ordering::SeqCst);
                async move {
                    assert_eq!(body["method"], "eth_call");
                    assert_eq!(body["params"][0]["to"], json!(contract));
                    assert_eq!(body["params"][1], "0x42");
                    let ids = if i.is_multiple_of(2) {
                        0..128
                    } else {
                        128..198
                    };
                    let ids: Vec<_> = ids.map(U256::from).collect();
                    let data = chain::outcome_balances_data(owner, &ids);
                    assert_eq!(body["params"][0]["data"], hex::encode_prefixed(data));
                    if i == 3 {
                        return Json(json!({"id":1,"error":{"code":-32005}}));
                    }
                    let mut reply = format!("0x{:064x}{:064x}", 32, ids.len());
                    for id in ids {
                        reply.push_str(&format!("{id:064x}"));
                    }
                    Json(json!({"id":1,"result":reply}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = PredictRpc::mock(format!("http://{}", listener.local_addr().unwrap()), 56);
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let block = ConfirmedBlock {
            number: U256::from(66),
            hash: B256::ZERO,
        };
        let ids: Vec<_> = (0..198).map(U256::from).collect();
        assert_eq!(
            rpc.outcomes_at(contract, owner, &ids, &block)
                .await
                .unwrap(),
            ids
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let err = rpc
            .outcomes_at(contract, owner, &ids, &block)
            .await
            .unwrap_err();
        assert!(err.is::<super::super::recovery::Retryable>());
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        server.abort();
    }

    #[test]
    fn rpc_read_limits_defer_without_retrying_broadcast_or_accepting_invalid_replies() {
        let response = |method, value| PredictRpc::response(method, value).unwrap_err();
        let retry = |e: &anyhow::Error| e.is::<super::super::recovery::Retryable>();
        for code in [-32603, -32002, -32005, 429] {
            let error = json!({"id":1,"error":{"code":code,"message":"sensitive detail"}});
            assert!(retry(&response("eth_call", error.clone())));
            let broadcast = response("eth_sendRawTransaction", error);
            assert!(!retry(&broadcast));
            assert!(!broadcast.to_string().contains("sensitive detail"));
        }
        for bad in [
            json!({"id":2,"error":{"code":-32005}}),
            json!({"id":1,"error":{"code":-32602}}),
            json!({"id":1,"error":{"code":429},"result":null}),
            json!({"id":1}),
        ] {
            assert!(!retry(&response("eth_blockNumber", bad)));
        }
        assert!(
            PredictRpc::response("eth_getTransactionReceipt", json!({"id":1,"result":null}))
                .unwrap()
                .is_null()
        );
    }

    #[tokio::test]
    async fn predict_account_requires_deployment_and_validator_owner_on_expected_chain() {
        let owner: Address = "0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf"
            .parse()
            .unwrap();
        let app = Router::new().route(
            "/",
            post(move |Json(v): Json<Value>| async move {
                let result = match v["method"].as_str().unwrap() {
                    "eth_chainId" => json!("0x61"),
                    "eth_getCode" => json!(if v["params"][0]
                        .as_str()
                        .unwrap()
                        .eq_ignore_ascii_case("0x1111111111111111111111111111111111111111")
                    {
                        "0x6001"
                    } else {
                        "0x"
                    }),
                    "eth_call" => json!(format!("0x{:0>64}", hex::encode(owner.as_slice()))),
                    _ => panic!("identity verification must not broadcast"),
                };
                Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let rpc = PredictRpc::mock(base.clone(), 97);
        let deposit: Address = "0x1111111111111111111111111111111111111111"
            .parse()
            .unwrap();
        rpc.verify_predict_account(deposit, owner).await.unwrap();
        assert!(
            rpc.verify_predict_account(Address::ZERO, owner)
                .await
                .is_err()
        );
        assert!(
            rpc.verify_predict_account(Address::repeat_byte(2), owner)
                .await
                .is_err()
        );
        assert!(
            rpc.verify_predict_account(deposit, Address::repeat_byte(3))
                .await
                .is_err()
        );
        assert!(
            PredictRpc::mock(base, 56)
                .verify_predict_account(deposit, owner)
                .await
                .is_err()
        );
        server.abort();
    }

    #[tokio::test]
    async fn approval_is_journaled_before_broadcast_and_unknown_is_not_retried() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let dir = tempfile::tempdir().unwrap();
        let signer = EoaSigner::new(
            &format!("0x{:064x}", 1),
            "0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf",
        )
        .unwrap();
        let identity = super::super::execution_state::PredictStateIdentity {
            schema_version: 2,
            wallet_mode: super::super::execution_config::PredictWalletMode::Eoa,
            chain_id: 97,
            wallet_address: signer.address().to_string(),
            maker_address: signer.address().to_string(),
            trader_id: "TEST-001".into(),
        };
        let mut state = PredictExecutionState::open(dir.path(), &identity).unwrap();
        let broadcasts = Arc::new(AtomicUsize::new(0));
        let count = broadcasts.clone();
        let journal = dir.path().join("approval-transactions.jsonl");
        let app = Router::new().route(
            "/",
            post(move |Json(v): Json<Value>| {
                let count = count.clone();
                let journal = journal.clone();
                async move {
                    let result = match v["method"].as_str().unwrap() {
                        "eth_chainId" => json!("0x61"),
                        "eth_getTransactionCount" => json!("0x4"),
                        "eth_gasPrice" => json!("0xb2d05e00"),
                        "eth_estimateGas" => json!("0xc350"),
                        "eth_getBalance" => json!("0xde0b6b3a7640000"),
                        "eth_sendRawTransaction" => {
                            let record: ChainRecord = serde_json::from_str(
                                std::fs::read_to_string(journal).unwrap().trim(),
                            )
                            .unwrap();
                            assert_eq!(record.status, TransactionStatus::Unknown);
                            count.fetch_add(1, Ordering::SeqCst);
                            // 模拟节点已接收但返回未知结果。
                            return Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":-32000}}));
                        }
                        _ => panic!("unexpected RPC"),
                    };
                    Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = PredictRpc {
            client: reqwest::Client::new(),
            url: format!("http://{}", listener.local_addr().unwrap()),
            chain_id: 97,
        };
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut config = PredictExecutionConfig::default();
        config.enabled = true;
        let step = chain::approvals(97, false, false, pm_contracts::OrderSide::Buy)
            .unwrap()
            .remove(0);
        assert!(
            rpc.approve(&step, U256::from(10), &signer, &config, &mut state)
                .await
                .is_err()
        );
        assert_eq!(broadcasts.load(Ordering::SeqCst), 0);
        config.dry_run = false;
        config.allow_approval_transactions = true;
        assert_eq!(
            rpc.approve(&step, U256::from(10), &signer, &config, &mut state)
                .await
                .unwrap(),
            TransactionStatus::Unknown
        );
        drop(state);
        let mut state = PredictExecutionState::open(dir.path(), &identity).unwrap();
        assert!(
            rpc.approve(&step, U256::from(10), &signer, &config, &mut state)
                .await
                .is_err()
        );
        assert_eq!(broadcasts.load(Ordering::SeqCst), 1);
        let mut record = state.transactions().values().next().unwrap().clone();
        record.chain_id = 56;
        assert!(state.append_transaction(record).is_err());
        server.abort();
    }

    #[tokio::test]
    async fn mock_rpc_approvals_and_delayed_or_failed_receipts() {
        let app=Router::new().route("/",post(|Json(v):Json<Value>|async move {
            let result=match v["method"].as_str().unwrap() {
                "eth_chainId"=>json!("0x61"),
                "eth_blockNumber"=>json!("0x11"),
                "eth_call"=>json!(format!("0x{:064x}",10)),
                "eth_getTransactionReceipt"=>{
                    let hash=v["params"][0].as_str().unwrap();
                    if hash.ends_with("00") {Value::Null} else {json!({"transactionHash":hash,
                        "status":if hash.ends_with("ff") {"0x0"}else{"0x1"},"blockNumber":if hash.ends_with("aa") {"0x11"}else{"0x10"}})}
                },_=>panic!("unexpected RPC")};
            Json(json!({"jsonrpc":"2.0","id":1,"result":result}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = PredictRpc {
            client: reqwest::Client::new(),
            url: format!("http://{}", listener.local_addr().unwrap()),
            chain_id: 97,
        };
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        rpc.verify_chain().await.unwrap();
        let step = chain::approvals(97, false, false, pm_contracts::OrderSide::Buy)
            .unwrap()
            .remove(0);
        assert_eq!(
            rpc.approval(&step, Address::ZERO, U256::from(10)).await,
            ApprovalState::Satisfied
        );
        assert_eq!(
            rpc.approval(&step, Address::ZERO, U256::from(11)).await,
            ApprovalState::Missing
        );
        for (suffix, expected) in [
            ("00", TransactionStatus::Submitted),
            ("aa", TransactionStatus::Submitted),
            ("bb", TransactionStatus::Confirmed),
            ("ff", TransactionStatus::Failed),
        ] {
            assert_eq!(
                rpc.transaction_status(&format!("0x{}{}", "01".repeat(31), suffix))
                    .await
                    .unwrap(),
                expected
            );
        }
        server.abort();
        server.await.ok();
        assert_eq!(
            rpc.approval(&step, Address::ZERO, U256::from(10)).await,
            ApprovalState::Unknown
        );
    }
}
