use super::execution_config::{PredictExecutionConfig, PredictExecutionSecrets};
use super::execution_state::{PredictExecutionState, PredictRecoveryRecord, RecoveryStatus};
use super::http_pool::{HttpPools, Lease};
use super::rate_limit::{Limits, RateLimited, Route};
use crate::telemetry;
use anyhow::{Result, ensure};
use pm_nautilus::venue::predict::orders::SignedOrder;
use reqwest::{
    Client, Method, StatusCode,
    header::{HeaderMap, HeaderValue},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::{Duration, Instant};

pub(super) const MAX_REMOVALS: usize = 100;
pub(super) const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

tokio::task_local! { static INPUT_RECEIVED: Option<u64>; }

pub(super) fn input_received() -> Option<u64> {
    INPUT_RECEIVED.try_with(|value| *value).ok().flatten()
}

pub(super) async fn with_input<T>(
    received_mono_ns: Option<u64>,
    future: impl std::future::Future<Output = T>,
) -> T {
    INPUT_RECEIVED.scope(received_mono_ns, future).await
}

// 响应原文可含签名和认证信息，任何错误都只返回固定类别。
#[derive(Clone)]
pub struct PredictRest {
    pub(super) pools: Option<std::sync::Arc<HttpPools>>,
    submit_client: Client,
    cancel_client: Client,
    query_client: Client,
    pub(super) limits: Limits,
    base: String,
    headers: HeaderMap,
    auth_token: Option<String>,
    api_key: Option<String>,
}

#[derive(Debug)]
pub(crate) struct SessionExpired;
impl std::fmt::Display for SessionExpired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Predict private session expired")
    }
}
impl std::error::Error for SessionExpired {}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Submission {
    Received {
        order_id: String,
        #[serde(default)]
        venue_details: std::collections::BTreeMap<String, Value>,
    },
    Rejected {
        reason: String,
    },
    Unknown,
}

impl Submission {
    pub fn order_update(
        &self,
        intent: &pm_contracts::TradeIntent,
        client_order_id: &str,
        now_ns: i64,
    ) -> Option<pm_contracts::OrderUpdate> {
        let (status, reason) = match self {
            Self::Received { .. } => (pm_contracts::OrderEventStatus::Submitted, String::new()),
            Self::Rejected { reason } => (pm_contracts::OrderEventStatus::Rejected, reason.clone()),
            Self::Unknown => return None,
        };
        Some(pm_contracts::OrderUpdate {
            market_id: intent.market_id.clone(),
            instrument_id: intent.instrument_id.clone(),
            client_order_id: client_order_id.into(),
            status,
            ts_event_ns: now_ns,
            ts_init_ns: now_ns,
            filled_quantity: 0.0,
            fill_correction: None,
            average_fill_price: None,
            reason,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct OrderIdentity {
    pub client_order_id: String,
    pub order_hash: String,
}

#[derive(Debug, PartialEq)]
pub enum Lookup {
    Found(RemoteOrder),
    Absent,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RemoteOrder {
    pub id: String,
    pub market_id: u64,
    pub amount: String,
    pub amount_filled: String,
    pub status: String,
    order: RemoteContractOrder,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct RemoteContractOrder {
    hash: String,
    maker: String,
    signer: String,
    token_id: String,
    side: u8,
    maker_amount: String,
    taker_amount: String,
}

impl RemoteOrder {
    pub fn hash(&self) -> &str {
        &self.order.hash
    }
    pub fn maker(&self) -> &str {
        &self.order.maker
    }
    pub fn signer(&self) -> &str {
        &self.order.signer
    }
    pub fn taker_amount(&self) -> &str {
        &self.order.taker_amount
    }
    pub fn token_id(&self) -> &str {
        &self.order.token_id
    }
    pub fn side(&self) -> u8 {
        self.order.side
    }
    pub fn maker_amount(&self) -> &str {
        &self.order.maker_amount
    }

    pub(crate) fn parse(value: Value) -> Result<Self> {
        let order: Self = serde_json::from_value(value)
            .map_err(|_| anyhow::anyhow!("Predict order response schema invalid"))?;
        ensure!(
            !order.id.is_empty() && valid_hash(order.hash()) && order.order.side <= 1,
            "Predict order identity invalid"
        );
        ensure!(
            matches!(
                order.status.as_str(),
                "OPEN" | "FILLED" | "EXPIRED" | "CANCELLED" | "INVALIDATED"
            ),
            "Predict order status unsupported"
        );
        for amount in [
            &order.amount,
            &order.amount_filled,
            &order.order.token_id,
            &order.order.maker_amount,
            &order.order.taker_amount,
        ] {
            ensure!(
                !amount.is_empty()
                    && amount.len() <= 78
                    && amount.bytes().all(|b| b.is_ascii_digit()),
                "Predict order amount invalid"
            );
        }
        ensure!(
            valid_address(&order.order.maker) && valid_address(&order.order.signer),
            "Predict order account invalid"
        );
        Ok(order)
    }
}

impl PredictRest {
    #[cfg(test)]
    pub(crate) fn mock(base: String) -> Self {
        Self::build(base, HeaderMap::new(), None).unwrap()
    }
    pub fn new(config: &PredictExecutionConfig, secrets: &PredictExecutionSecrets) -> Result<Self> {
        ensure!(config.enabled, "Predict REST execution is disabled");
        config.validate()?;
        let mut headers = HeaderMap::new();
        if let Some(key) = &secrets.api_key {
            headers.insert("x-api-key", secret_header(key)?);
        }
        if let Some(jwt) = &secrets.jwt {
            headers.insert("authorization", secret_header(&format!("Bearer {jwt}"))?);
        }
        Self::build(config.api_origin()?, headers, secrets.api_key.clone())
    }

    fn build(base: String, headers: HeaderMap, api_key: Option<String>) -> Result<Self> {
        // 分别建池。克隆 PredictRest 时复用各自的连接，三类请求仍共用限频额度。
        let client = || {
            Client::builder()
                .timeout(HTTP_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|_| anyhow::anyhow!("Predict HTTP client initialization failed"))
        };
        Ok(Self {
            pools: None,
            submit_client: client()?,
            cancel_client: client()?,
            query_client: client()?,
            limits: Limits::default(),
            base,
            headers,
            auth_token: None,
            api_key,
        })
    }

    pub(super) fn enable_maker_http(&mut self, config: &PredictExecutionConfig) -> Result<()> {
        self.pools = Some(std::sync::Arc::new(HttpPools::new(&config.http)?));
        Ok(())
    }

    pub(super) async fn warmup(&self) {
        if let Some(pools) = &self.pools {
            futures_util::future::join_all(
                pools.startup().into_iter().map(|slot| self.probe(slot)),
            )
            .await;
        }
    }

    // 只读账户接口使用普通额度，连接复用指定槽位。保温失败不改变账户状态。
    pub(super) async fn probe(&self, slot: Lease) {
        if !self.limits.take_probe() {
            return;
        }
        let request = self.request_on(Method::GET, "/account", &[], None, Some(slot), true);
        let _ = tokio::time::timeout(Duration::from_millis(500), request).await;
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        body: Option<&Value>,
    ) -> Result<(StatusCode, Value)> {
        self.request_on(method, path, query, body, None, false)
            .await
    }

    async fn request_admitted(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        body: Option<&Value>,
    ) -> Result<(StatusCode, Value)> {
        self.request_on(method, path, query, body, None, true).await
    }

    async fn request_on(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        body: Option<&Value>,
        mut slot: Option<Lease>,
        admitted: bool,
    ) -> Result<(StatusCode, Value)> {
        let route = Route::new(&method, path);
        if let Some(pools) = &self.pools
            && slot.is_none()
        {
            slot = Some(pools.acquire(route, path).await);
        }
        if !admitted {
            self.limits.take(route)?;
        }
        let private_read = method == Method::GET && path != "/auth/message";
        let retryable_request = method == Method::GET || matches!(path, "/auth" | "/orders/remove");
        let client = slot.as_mut().map(Lease::begin).unwrap_or(match route {
            Route::Submit => &self.submit_client,
            Route::Cancel => &self.cancel_client,
            Route::TradingRead | Route::Other => &self.query_client,
        });
        let mut request = client
            .request(method, format!("{}/v1{path}", self.base))
            .headers(self.headers.clone())
            .query(query);
        if route == Route::Cancel {
            // 给停机清理留出重试时间，超时按结果未知处理，不能释放余量。
            request = request.timeout(Duration::from_secs(1));
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let observed = matches!(path, "/orders" | "/orders/batch" | "/orders/remove")
            .then(|| {
                let stamp = telemetry::Stamp::now();
                let elapsed = if matches!(path, "/orders" | "/orders/batch") {
                    INPUT_RECEIVED
                        .try_with(|received| received.and_then(|ns| stamp.mono_ns.checked_sub(ns)))
                        .ok()
                        .flatten()
                } else {
                    None
                };
                telemetry::request_start(stamp, elapsed)
            })
            .flatten();
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                if let Some(observed) = observed {
                    observed.finish(None, "transport_unknown");
                }
                return Err(super::recovery::transport(error));
            }
        };
        let status = response.status();
        if let Some(observed) = &observed {
            observed.checkpoint("http_headers", status.as_u16());
        }
        if let Err(error) = self.limits.observe(
            route,
            response.headers(),
            status == StatusCode::TOO_MANY_REQUESTS,
        ) {
            if let Some(observed) = observed {
                observed.finish(Some(status.as_u16()), "http_error");
            }
            return Err(error);
        }
        if retryable_request {
            if let Err(error) = super::recovery::check_status(&response) {
                if let Some(observed) = observed {
                    observed.finish(Some(status.as_u16()), "http_error");
                }
                return Err(error);
            }
        }
        if status == StatusCode::UNAUTHORIZED && (private_read || path == "/orders/remove") {
            if let Some(observed) = observed {
                observed.finish(Some(status.as_u16()), "session_expired");
            }
            return Err(SessionExpired.into());
        }
        if status == StatusCode::NOT_FOUND && private_read && path.starts_with("/markets/") {
            return Ok((status, Value::Null));
        }
        let server_date = response
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
            .filter(|v| v.len() <= 64)
            .map(str::to_owned);
        let body = match response.bytes().await {
            Ok(bytes) => {
                if let Some(slot) = &mut slot {
                    slot.received();
                }
                if let Some(observed) = &observed {
                    observed.checkpoint("http_body", status.as_u16());
                }
                serde_json::from_slice::<Value>(&bytes)
                    .map_err(|_| anyhow::anyhow!("Predict HTTP response schema invalid"))
            }
            Err(error) => Err(super::recovery::response(error)),
        };
        if let Some(observed) = observed {
            observed.finish(
                Some(status.as_u16()),
                if body.is_ok() {
                    "response"
                } else {
                    "invalid_response"
                },
            );
        }
        let mut body = body?;
        if matches!(path, "/orders" | "/orders/batch") && status.is_success() {
            if let Some(date) = server_date {
                body["_httpDate"] = date.into();
            }
        }
        Ok((status, body))
    }

    pub async fn authenticate(&mut self, wallet: &super::wallet::WalletExecution) -> Result<()> {
        let message = self.auth_message().await?;
        self.authenticate_proof(wallet.auth_proof(&message)?).await
    }

    pub(super) async fn auth_message(&self) -> Result<String> {
        let (status, body) = self
            .request(Method::GET, "/auth/message", &[], None)
            .await?;
        ensure!(
            status == StatusCode::OK && body["success"] == true,
            "Predict auth message request failed"
        );
        let message = body["data"]["message"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Predict auth message schema invalid"))?;
        Ok(message.to_owned())
    }

    pub(super) async fn authenticate_proof(&mut self, payload: Value) -> Result<()> {
        let (status, body) = self
            .request(Method::POST, "/auth", &[], Some(&payload))
            .await?;
        ensure!(
            status.is_success() && body["success"] == true,
            "Predict authentication rejected"
        );
        let token = body["data"]["token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow::anyhow!("Predict auth token schema invalid"))?;
        self.headers
            .insert("authorization", secret_header(&format!("Bearer {token}"))?);
        self.auth_token = Some(token.to_owned());
        Ok(())
    }

    pub(crate) fn auth_token(&self) -> Option<&str> {
        self.auth_token.as_deref()
    }

    pub(crate) fn api_key(&self) -> Option<&str> {
        self.api_key.as_deref()
    }

    // 恢复记录必须由调用方先追加；本函数绝不自动重试 POST。
    pub async fn submit(
        &self,
        identity: &OrderIdentity,
        signed: &SignedOrder,
    ) -> Result<Submission> {
        self.submit_on(identity, signed, None).await
    }

    pub(super) async fn submit_on(
        &self,
        identity: &OrderIdentity,
        signed: &SignedOrder,
        slot: Option<Lease>,
    ) -> Result<Submission> {
        ensure!(
            valid_client_id(&identity.client_order_id)
                && identity.order_hash == signed.hash.to_string(),
            "Predict submission identity mismatch"
        );
        telemetry::scope(vec![identity.order_hash.clone()], "submit", async {
            let result = match self
                .request_on(
                    Method::POST,
                    "/orders",
                    &[],
                    Some(&signed.payload()),
                    slot,
                    false,
                )
                .await
            {
                Ok((status, body)) => {
                    if telemetry::diagnostic_enabled() {
                        if let Some(until) = body["data"]
                            .get("removalLockedUntil")
                            .filter(|v| v.is_number() || v.as_str().is_some_and(|s| s.len() <= 64))
                        {
                            telemetry::emit(telemetry::Observation::Diagnostic(
                                telemetry::Diagnostic {
                                    scope: "predict_submit",
                                    id: identity.client_order_id.clone(),
                                    stage: "removal_locked_until",
                                    stamp: telemetry::Stamp::now(),
                                    value: Some(until.to_string()),
                                },
                            ));
                        }
                    }
                    classify_submission(status, &body, &identity.order_hash)
                }
                Err(error) if error.is::<RateLimited>() => Submission::Rejected {
                    reason: "predict_rate_limit".into(),
                },
                Err(_) => Submission::Unknown,
            };
            telemetry::business(
                &identity.order_hash,
                match &result {
                    Submission::Received { .. } => "received",
                    Submission::Rejected { .. } => "rejected",
                    Submission::Unknown => "unknown",
                },
            );
            Ok(result)
        })
        .await
    }

    // V1 批量接口同市场最多 15 笔。交易所按订单扣额度，结果按原请求顺序返回。
    pub(super) async fn submit_batch(
        &self,
        orders: &[(OrderIdentity, SignedOrder)],
    ) -> Vec<Submission> {
        let hashes: Vec<_> = orders
            .iter()
            .map(|(identity, _)| identity.order_hash.clone())
            .collect();
        telemetry::scope(hashes.clone(), "submit", async {
            let data = orders
                .iter()
                .map(|(_, order)| order.payload()["data"].take())
                .collect::<Vec<_>>();
            let results = match self.limits.take_submits(orders.len()) {
                Err(_) => vec![
                    Submission::Rejected {
                        reason: "predict_rate_limit".into()
                    };
                    orders.len()
                ],
                Ok(()) => match self
                    .request_admitted(
                        Method::POST,
                        "/orders/batch",
                        &[],
                        Some(&json!({"data":data})),
                    )
                    .await
                {
                    Ok((status, body)) => classify_batch(status, &body, &hashes),
                    Err(e) if e.is::<RateLimited>() => vec![
                        Submission::Rejected {
                            reason: "predict_rate_limit".into()
                        };
                        orders.len()
                    ],
                    Err(_) => vec![Submission::Unknown; orders.len()],
                },
            };
            for (hash, result) in hashes.iter().zip(&results) {
                telemetry::business(
                    hash,
                    match result {
                        Submission::Received { .. } => "received",
                        Submission::Rejected { .. } => "rejected",
                        Submission::Unknown => "unknown",
                    },
                );
            }
            results
        })
        .await
    }

    pub fn reserve_submission(
        &self,
        state: &mut PredictExecutionState,
        identity: &OrderIdentity,
        signed: &SignedOrder,
        steps: &[pm_nautilus::venue::predict::chain::Approval],
        intent: &pm_contracts::TradeIntent,
        now_ns: i64,
    ) -> Result<()> {
        ensure!(
            valid_client_id(&identity.client_order_id)
                && identity.order_hash == signed.hash.to_string(),
            "Predict journaled submission identity mismatch"
        );
        let record = PredictRecoveryRecord {
            schema_version: 1,
            updated_at_ns: now_ns,
            client_order_id: identity.client_order_id.clone(),
            order_hash: Some(identity.order_hash.clone()),
            status: RecoveryStatus::Unknown,
            details: Some(super::execution_state::OrderDetails {
                execution_evidence: super::execution_state::ExecutionEvidence {
                    execution_semantics_version: Some(2),
                    ..Default::default()
                },
                submitted_session: state.session_id,
                approval_scope: steps.to_vec(),
                verification_required: None,
                intent: intent.clone(),
                maker_amount: signed.payload()["data"]["order"]["makerAmount"]
                    .as_str()
                    .expect("signed maker amount")
                    .into(),
                taker_amount: signed.payload()["data"]["order"]["takerAmount"]
                    .as_str()
                    .expect("signed taker amount")
                    .into(),
                token_id: signed.payload()["data"]["order"]["tokenId"]
                    .as_str()
                    .expect("signed token")
                    .into(),
                created_at_ns: now_ns,
                order_id: None,
                filled_wei: "0".into(),
                net_filled_wei: "0".into(),
                applied_settlement_ids: vec![],
                fee_rate_bps: signed.payload()["data"]["order"]["feeRateBps"]
                    .as_str()
                    .and_then(|value| value.parse().ok()),
                settlements: Default::default(),
                order_status: pm_contracts::OrderEventStatus::Submitted,
                pending_cancel: false,
                rejection_reason: None,
            }),
        };
        telemetry::diagnostic("predict_submit", &identity.client_order_id, "reserve_start");
        state.reserve(&record)?;
        telemetry::diagnostic("predict_submit", &identity.client_order_id, "reserved");
        Ok(())
    }

    pub fn apply_submission(
        &self,
        state: &mut PredictExecutionState,
        identity: &OrderIdentity,
        result: &Submission,
        now_ns: i64,
    ) -> Result<()> {
        let mut record = state
            .records()
            .get(&identity.client_order_id)
            .filter(|r| r.order_hash.as_deref() == Some(identity.order_hash.as_str()))
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Predict response identity not reserved"))?;
        let details = record.details.as_mut().expect("reserved order details");
        telemetry::diagnostic(
            "predict_submit",
            &identity.client_order_id,
            "result_received",
        );
        match result {
            Submission::Received {
                order_id,
                venue_details,
            } => {
                ensure!(
                    details.order_id.as_ref().is_none_or(|id| id == order_id),
                    "Predict submit response order identity mismatch"
                );
                details.order_id = Some(order_id.clone());
                details
                    .execution_evidence
                    .venue_details
                    .extend(venue_details.clone());
                details.execution_evidence.lock_received_ns = Some(now_ns);
                details.execution_evidence.lock_delay_ns = removal_delay_ns(venue_details);
            }
            Submission::Rejected { reason } => {
                if details.execution_evidence.accepted_source.is_some()
                    || !details.settlements.is_empty()
                    || super::account::terminal(record.status)
                {
                    details.verification_required = Some("submit_response_conflict".into());
                } else {
                    record.status = RecoveryStatus::Rejected;
                    details.order_status = pm_contracts::OrderEventStatus::Rejected;
                    details.pending_cancel = false;
                    details.rejection_reason = Some(reason.clone());
                }
            }
            Submission::Unknown => {}
        }
        record.updated_at_ns = now_ns;
        state.append(&record)?;
        telemetry::diagnostic(
            "predict_submit",
            &identity.client_order_id,
            "result_persisted",
        );
        Ok(())
    }

    pub async fn submit_journaled(
        &self,
        state: &mut PredictExecutionState,
        identity: &OrderIdentity,
        signed: &SignedOrder,
        steps: &[pm_nautilus::venue::predict::chain::Approval],
        intent: &pm_contracts::TradeIntent,
        now_ns: i64,
    ) -> Result<Submission> {
        self.reserve_submission(state, identity, signed, steps, intent, now_ns)?;
        let result = self.submit(identity, signed).await?;
        self.apply_submission(state, identity, &result, pm_market_data::time::now_ns())?;
        Ok(result)
    }

    pub async fn reconcile_journaled(
        &self,
        state: &mut PredictExecutionState,
        identity: &OrderIdentity,
        now_ns: i64,
    ) -> Result<Reconciliation> {
        let previous = state
            .records()
            .get(&identity.client_order_id)
            .filter(|r| r.order_hash.as_deref() == Some(&identity.order_hash))
            .ok_or_else(|| anyhow::anyhow!("Predict reconciliation identity not reserved"))?
            .clone();
        let result = self.reconcile(identity).await?;
        let status = match &result {
            Reconciliation::Accepted(_) => RecoveryStatus::Accepted,
            Reconciliation::Rejected(_) => RecoveryStatus::Rejected,
            Reconciliation::Absent => previous.status,
        };
        state.append(&PredictRecoveryRecord {
            updated_at_ns: now_ns,
            status,
            ..previous
        })?;
        Ok(result)
    }

    pub async fn order(&self, hash: &str) -> Result<Lookup> {
        ensure!(valid_hash(hash), "Invalid Predict order hash");
        let (status, body) = self
            .request(Method::GET, &format!("/orders/{hash}"), &[], None)
            .await?;
        if status == StatusCode::NOT_FOUND
            && body["success"] == false
            && body["error"] == "not_found"
        {
            return Ok(Lookup::Absent);
        }
        ensure!(
            status == StatusCode::OK && body["success"] == true,
            "Predict order query failed"
        );
        let order = RemoteOrder::parse(body["data"].clone())?;
        ensure!(
            order.hash().eq_ignore_ascii_case(hash),
            "Predict order query hash mismatch"
        );
        Ok(Lookup::Found(order))
    }

    pub async fn open_orders(&self) -> Result<Vec<RemoteOrder>> {
        self.pages("/orders", vec![("status".into(), "OPEN".into())])
            .await?
            .into_iter()
            .map(RemoteOrder::parse)
            .collect()
    }

    pub async fn positions(&self) -> Result<Vec<Value>> {
        self.pages("/positions", vec![]).await
    }

    pub async fn account_address(&self) -> Result<String> {
        let (status, body) = self.request(Method::GET, "/account", &[], None).await?;
        ensure!(
            status == StatusCode::OK && body["success"] == true,
            "Predict account query failed"
        );
        let address = body["data"]["address"]
            .as_str()
            .filter(|s| valid_address(s))
            .ok_or_else(|| anyhow::anyhow!("Predict account address invalid"))?;
        Ok(address.into())
    }

    pub async fn market(&self, id: u64) -> Result<Value> {
        let (status, body) = self
            .request(Method::GET, &format!("/markets/{id}"), &[], None)
            .await?;
        ensure!(
            status == StatusCode::OK && body["success"] == true,
            "Predict execution market query failed"
        );
        Ok(body["data"].clone())
    }

    pub(crate) async fn inventory_market(&self, id: u64) -> Result<Option<Value>> {
        let (status, body) = self
            .request(Method::GET, &format!("/markets/{id}"), &[], None)
            .await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure!(
            status == StatusCode::OK && body["success"] == true,
            "Predict inventory market query failed"
        );
        Ok(Some(body["data"].clone()))
    }

    pub async fn book(
        &self,
        id: u64,
        chain_id: u64,
        outcome: pm_contracts::Outcome,
    ) -> Result<pm_nautilus::venue::predict::orders::MarketBook> {
        use pm_nautilus::venue::predict::orders::{MarketBook, wei};
        let started = Instant::now();
        let (status, body) = self
            .request(Method::GET, &format!("/markets/{id}/orderbook"), &[], None)
            .await?;
        let received_ns = pm_market_data::time::now_ns();
        ensure!(
            started.elapsed() <= Duration::from_secs(1),
            "Predict execution book request exceeded freshness limit"
        );
        ensure!(
            status == StatusCode::OK
                && body["success"] == true
                && body["data"]["marketId"].as_u64() == Some(id),
            "Predict execution book unavailable"
        );
        let d = &body["data"];
        let parse = |key: &str| -> Result<Vec<(alloy_primitives::U256, alloy_primitives::U256)>> {
            d[key]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("Predict book depth invalid"))?
                .iter()
                .map(|level| {
                    let row = level
                        .as_array()
                        .filter(|r| r.len() == 2)
                        .ok_or_else(|| anyhow::anyhow!("Predict book level invalid"))?;
                    Ok((wei(&row[0].to_string())?, wei(&row[1].to_string())?))
                })
                .collect()
        };
        let mut asks = parse("asks")?;
        let mut bids = parse("bids")?;
        if outcome == pm_contracts::Outcome::No {
            let one = wei("1")?;
            let invert =
                |levels: Vec<(alloy_primitives::U256, alloy_primitives::U256)>| -> Result<Vec<_>> {
                    levels
                        .into_iter()
                        .map(|(p, q)| {
                            Ok((
                                one.checked_sub(p).ok_or_else(|| {
                                    anyhow::anyhow!("Predict book price exceeds one")
                                })?,
                                q,
                            ))
                        })
                        .collect()
                };
            let no_asks = invert(bids)?;
            bids = invert(asks)?;
            asks = no_asks;
        }
        let source_update_ns = d["updateTimestampMs"]
            .as_i64()
            .filter(|n| *n > 0)
            .and_then(|n| n.checked_mul(1_000_000))
            .ok_or_else(|| anyhow::anyhow!("Predict book timestamp invalid"))?;
        Ok(MarketBook {
            market_id: id,
            chain_id,
            timestamp_ns: received_ns,
            source_update_ns,
            asks,
            bids,
        })
    }

    pub async fn matches(&self, signer_address: &str, after_ms: Option<i64>) -> Result<Vec<Value>> {
        ensure!(
            valid_address(signer_address),
            "Invalid Predict match signer"
        );
        let mut query = vec![("signerAddress".into(), signer_address.into())];
        if let Some(after) = after_ms {
            ensure!(after >= 0, "Predict match cursor invalid");
            query.push(("executedAfter".into(), after.to_string()));
        }
        self.pages("/orders/matches", query).await
    }

    async fn pages(&self, path: &str, mut query: Vec<(String, String)>) -> Result<Vec<Value>> {
        query.push(("first".into(), "100".into()));
        let mut cursors = std::collections::HashSet::new();
        let mut result = Vec::new();
        for _ in 0..100 {
            let (status, body) = self.request(Method::GET, path, &query, None).await?;
            ensure!(
                status == StatusCode::OK && body["success"] == true,
                "Predict account query failed"
            );
            let data = body["data"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("Predict page schema invalid"))?;
            result.extend(data.iter().cloned());
            let cursor = match body.get("cursor") {
                None | Some(Value::Null) => return Ok(result),
                Some(Value::String(s)) if s.is_empty() => return Ok(result),
                Some(Value::String(s)) if s.len() <= 1024 => s.clone(),
                _ => anyhow::bail!("Predict pagination cursor invalid"),
            };
            ensure!(
                cursors.insert(cursor.clone()),
                "Predict pagination cursor repeated"
            );
            query.retain(|(key, _)| key != "after");
            query.push(("after".into(), cursor));
        }
        anyhow::bail!("Predict account pagination limit reached")
    }

    pub async fn reconcile(&self, identity: &OrderIdentity) -> Result<Reconciliation> {
        ensure!(
            valid_client_id(&identity.client_order_id),
            "Invalid Predict client id"
        );
        match self.order(&identity.order_hash).await? {
            Lookup::Found(order) => Ok(Reconciliation::from_order(order)),
            Lookup::Absent => {
                let orders = self.open_orders().await?;
                if let Some(order) = orders
                    .into_iter()
                    .find(|o| o.hash().eq_ignore_ascii_case(&identity.order_hash))
                {
                    Ok(Reconciliation::from_order(order))
                } else {
                    // absent 只表示本次完整查询未找到，不能证明历史上从未撮合。
                    Ok(Reconciliation::Absent)
                }
            }
        }
    }

    pub async fn remove(&self, order_id: &str) -> Result<Removal> {
        ensure!(
            !order_id.is_empty() && order_id.len() <= 128,
            "Invalid Predict removal id"
        );
        self.limits.take(Route::Cancel)?;
        Ok(self.remove_admitted(vec![order_id.to_owned()]).await?[0])
    }

    // Session 在写入撤单派发证据前已取得一次请求许可，整批只扣一次。
    pub(super) async fn remove_admitted(&self, ids: Vec<String>) -> Result<Vec<Removal>> {
        self.remove_on(ids, None).await
    }

    pub(super) async fn remove_on(
        &self,
        ids: Vec<String>,
        slot: Option<Lease>,
    ) -> Result<Vec<Removal>> {
        ensure!(
            (1..=MAX_REMOVALS).contains(&ids.len())
                && ids.iter().all(|id| !id.is_empty() && id.len() <= 128),
            "Invalid Predict removal ids"
        );
        telemetry::scope(ids.clone(), "cancel", async {
            let (status, body) = self
                .request_on(
                    Method::POST,
                    "/orders/remove",
                    &[],
                    Some(&json!({"data":{"ids":ids}})),
                    slot,
                    true,
                )
                .await?;
            let mut results = vec![Removal::Unknown; ids.len()];
            if status.is_success() && body["success"] == true {
                let mut by_id = std::collections::HashMap::new();
                for (key, outcome) in [
                    ("removed", Removal::Removed),
                    ("noop", Removal::Noop),
                    ("rejected", Removal::Locked),
                ] {
                    for row in body[key]
                        .as_array()
                        .ok_or_else(|| anyhow::anyhow!("Predict removal schema invalid"))?
                    {
                        let id = row
                            .as_str()
                            .ok_or_else(|| anyhow::anyhow!("Predict removal id invalid"))?;
                        by_id
                            .entry(id)
                            .and_modify(|v| *v = Removal::Unknown)
                            .or_insert(outcome);
                    }
                }
                for (id, result) in ids.iter().zip(&mut results) {
                    if let Some(value) = by_id.get(id.as_str()) {
                        *result = *value;
                    }
                }
            }
            for (id, result) in ids.iter().zip(&results) {
                telemetry::business(
                    id,
                    match result {
                        Removal::Removed => "removed",
                        Removal::Noop => "noop",
                        Removal::Locked => "locked",
                        Removal::Unknown => "unknown",
                    },
                );
            }
            Ok(results)
        })
        .await
    }
}

#[derive(Debug, PartialEq)]
pub enum Reconciliation {
    Accepted(RemoteOrder),
    Rejected(RemoteOrder),
    Absent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    Removed,
    Noop,
    Locked,
    Unknown,
}
impl Reconciliation {
    fn from_order(order: RemoteOrder) -> Self {
        if order.status == "INVALIDATED" {
            Self::Rejected(order)
        } else {
            Self::Accepted(order)
        }
    }
}

// 只保存官方机器码，不保存可能回显凭证、签名或请求内容的 message。
fn rejection_code(body: &Value) -> Option<&str> {
    const KNOWN: &[&str] = &[
        "unauthorized",
        "forbidden",
        "not_found",
        "gone",
        "too_many_requests",
        "internal_server_error",
        "bad_gateway",
        "service_unavailable",
        "bad_request",
        "activity_invalid_input",
        "activity_lock_rejected",
        "activity_state_conflict",
        "invalid_cursor",
        "token_not_found",
        "create_order_invalid_fee_rate_bps",
        "create_order_invalid_nonce",
        "create_order_invalid_salt",
        "create_order_invalid_slippage_bps",
        "create_order_invalid_signer_address",
        "create_order_invalid_token_id",
        "create_order_invalid_signature_hex",
        "create_order_invalid_expiration_timestamp",
        "create_order_invalid_numeric_value",
        "create_order_invalid_decimal_value",
        "create_order_market_token_not_found",
        "create_order_market_not_trading",
        "create_order_market_orders_disabled",
        "create_order_trading_disabled",
        "create_order_signer_mismatch",
        "create_order_reserved_balance_policy_invalid",
        "create_order_fill_or_kill_not_supported",
        "create_order_post_only_not_supported",
        "create_order_maker_signer_mismatch",
        "create_order_expiry_too_far",
        "create_order_expiry_too_soon",
        "create_order_min_order_value_not_met",
        "create_order_min_order_size_not_met",
        "create_order_limit_amounts_mismatch",
        "create_order_price_precision_too_high",
        "create_order_market_amounts_mismatch",
        "create_order_slippage_non_market",
        "create_order_maker_fee_out_of_range",
        "create_order_taker_fee_out_of_range",
        "create_order_fee_rate_too_low",
        "create_order_price_field_zero",
        "create_order_amount_field_zero",
        "create_order_price_field_precision_invalid",
        "create_order_contract_order_expired",
        "create_order_contract_invalid_signature",
        "create_order_contract_fee_too_high",
        "create_order_contract_invalid_token_id",
        "create_order_contract_order_filled_or_cancelled",
        "create_order_contract_invalid_nonce",
        "create_order_contract_invalid_signature_length",
        "create_order_contract_paused",
        "create_order_exchange_paused",
        "create_order_unsupported_wallet",
        "create_order_hash_mismatch",
        "create_order_duplicate_order",
        "create_order_max_orders_per_market_exceeded",
        "create_order_insufficient_collateral_allowance",
        "create_order_insufficient_collateral_balance",
        "create_order_exchange_not_approved",
        "create_order_neg_risk_adapter_not_approved",
        "create_order_insufficient_shares_balance",
        "create_order_price_out_of_range",
        "blocktrade_duplicate_order",
        "blocktrade_self_fulfil",
        "blocktrade_fulfil_symmetry",
        "blocktrade_complement_not_supported",
        "blocktrade_max_open_orders_exceeded",
    ];
    body["error"].as_str().filter(|code| KNOWN.contains(code))
}

// Date 按秒向下取整；以接收时点加差值会保守延后，不能用未校准墙钟提前放行。
pub(super) fn removal_delay_ns(details: &std::collections::BTreeMap<String, Value>) -> Option<u64> {
    let until =
        chrono::DateTime::parse_from_rfc3339(details.get("removalLockedUntil")?.as_str()?).ok()?;
    let server = chrono::DateTime::parse_from_rfc2822(details.get("httpDate")?.as_str()?).ok()?;
    let ns = until.signed_duration_since(server).num_nanoseconds()?;
    Some(u64::try_from(ns.max(0)).ok()?)
}

fn classify_batch(status: StatusCode, body: &Value, hashes: &[String]) -> Vec<Submission> {
    let unknown = || vec![Submission::Unknown; hashes.len()];
    if status != StatusCode::OK {
        if status.is_client_error()
            && body["success"] == false
            && body["code"].as_u64() == Some(u64::from(status.as_u16()))
        {
            return hashes
                .iter()
                .map(|h| classify_submission(status, body, h))
                .collect();
        }
        return unknown();
    }
    let Some(rows) = body["data"]
        .as_array()
        .filter(|rows| body["success"] == true && rows.len() == hashes.len())
    else {
        return unknown();
    };
    let mut ids = std::collections::HashSet::new();
    if rows.iter().zip(hashes).any(|(row, h)| {
        row["orderHash"]
            .as_str()
            .is_some_and(|v| !v.is_empty() && !v.eq_ignore_ascii_case(h))
            || row["orderId"]
                .as_str()
                .filter(|v| !v.is_empty())
                .is_some_and(|v| !ids.insert(v))
    }) {
        return unknown();
    }
    rows.iter()
        .zip(hashes)
        .map(|(row, hash)| {
            match row["status"].as_str() {
                Some("CREATED") => {
                    let mut item = json!({"success":true,"data":row});
                    item["data"]["code"] = "CREATED".into();
                    if let Some(date) = body.get("_httpDate") {
                        item["_httpDate"] = date.clone();
                    }
                    classify_submission(StatusCode::CREATED, &item, hash)
                }
                Some("REJECTED" | "FAILED" | "ERROR")
                    if row["orderId"].is_null() && row["error"].is_string() =>
                {
                    Submission::Rejected {
                        reason: rejection_code(row)
                            .map(|e| format!("predict_validation:{e}"))
                            .unwrap_or_else(|| "predict_validation".into()),
                    }
                }
                // DUPLICATE 可能指向仍活跃的原单。缺少创建证据时保留原哈希并对账，不能释放额度。
                _ => Submission::Unknown,
            }
        })
        .collect()
}

fn classify_submission(status: StatusCode, body: &Value, hash: &str) -> Submission {
    if status == StatusCode::CREATED && body["success"] == true {
        let data = &body["data"];
        if data["orderHash"]
            .as_str()
            .is_some_and(|h| h.eq_ignore_ascii_case(hash))
            && data["code"].as_str().is_some_and(|s| !s.is_empty())
        {
            if let Some(id) = data["orderId"].as_str().filter(|s| !s.is_empty()) {
                let mut venue_details = std::collections::BTreeMap::new();
                if let Some(value) = data.get("removalLockedUntil") {
                    if value.is_null() || value.as_str().is_some_and(|s| s.len() <= 64) {
                        venue_details.insert("removalLockedUntil".into(), value.clone());
                    } else {
                        venue_details.insert(
                            "removalLockDiagnostic".into(),
                            "invalid_type_or_length".into(),
                        );
                    }
                }
                if let Some(date) = body.get("_httpDate") {
                    venue_details.insert("httpDate".into(), date.clone());
                }
                return Submission::Received {
                    order_id: id.into(),
                    venue_details,
                };
            }
        }
        return Submission::Unknown;
    }
    if body["success"] == false && body["code"].as_u64() == Some(u64::from(status.as_u16())) {
        let reason = match status.as_u16() {
            400 | 422 => "validation",
            401 | 403 => "authentication",
            429 => "rate_limit",
            _ => return Submission::Unknown,
        };
        return Submission::Rejected {
            reason: rejection_code(body)
                .map(|code| format!("predict_{reason}:{code}"))
                .unwrap_or_else(|| format!("predict_{reason}")),
        };
    }
    Submission::Unknown
}

fn secret_header(value: &str) -> Result<HeaderValue> {
    let mut header = HeaderValue::from_str(value)
        .map_err(|_| anyhow::anyhow!("Predict credential header invalid"))?;
    header.set_sensitive(true);
    Ok(header)
}

fn valid_hash(value: &str) -> bool {
    value.len() == 66
        && value.starts_with("0x")
        && value[2..].bytes().all(|b| b.is_ascii_hexdigit())
}
fn valid_address(value: &str) -> bool {
    value.len() == 42
        && value.starts_with("0x")
        && value[2..].bytes().all(|b| b.is_ascii_hexdigit())
}
fn valid_client_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        extract::State,
        response::IntoResponse,
        routing::{get, post},
    };
    use pm_nautilus::venue::predict::orders::EoaSigner;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    const ADDRESS: &str = "0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf";

    #[test]
    fn execution_client_defaults_to_direct_and_respects_instance_override() {
        crate::initialize_tls();
        let mut instance = json!({
            "venue":"predict","dataConfig":"unused","rvArtifact":"unused","pricingArtifact":"unused",
            "modelKind":"har_fhs","predictExecution":{
                "enabled":true,"stateDir":"predict-state","walletAddress":ADDRESS
            }
        });
        let secrets = PredictExecutionSecrets {
            wallet_mode: Default::default(),
            api_key: None,
            jwt: None,
            rpc_url: String::new(),
            private_key: String::new(),
            predict_account: None,
        };
        for (url, expected) in [
            (None, "https://api.d.predict.fun"),
            (
                Some("https://api.d.predict.fun/v1"),
                "https://api.d.predict.fun",
            ),
            (
                Some("https://api.predict.fun/v1"),
                "https://api.predict.fun",
            ),
        ] {
            if let Some(url) = url {
                instance["predictExecution"]["apiBaseUrl"] = json!(url);
            }
            let config: crate::config::RuntimeConfig =
                serde_json::from_value(instance.clone()).unwrap();
            let rest = PredictRest::new(&config.predict_execution, &secrets).unwrap();
            assert_eq!(rest.base, expected);
            assert_eq!(
                config.predict_execution.websocket_url.as_deref(),
                Some("wss://ws.predict.fun/ws")
            );
        }
    }

    #[tokio::test]
    async fn submit_cancel_and_query_reuse_separate_connections_with_shared_limits() {
        use axum::extract::ConnectInfo;
        use std::net::SocketAddr;

        use std::collections::BTreeSet;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let peers = seen.clone();
        let app = Router::new().fallback(
            move |ConnectInfo(peer): ConnectInfo<SocketAddr>, req: axum::extract::Request| {
                peers.lock().unwrap().push((
                    req.method().clone(),
                    req.uri().path().to_owned(),
                    u64::from(peer.port()),
                ));
                async move { Json(json!({"port": peer.port()})) }
            },
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest = PredictRest::mock(format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .unwrap()
        });
        async fn port(rest: &PredictRest, method: Method, path: &str) -> u64 {
            let (_, body) = rest.request(method, path, &[], None).await.unwrap();
            body["port"].as_u64().unwrap()
        }
        let submit = port(&rest, Method::POST, "/orders").await;
        let cancel = port(&rest, Method::POST, "/orders/remove").await;
        let query = port(&rest, Method::GET, "/orders").await;
        assert!(submit != cancel && submit != query && cancel != query);
        let clone = rest.clone();
        assert_eq!(port(&clone, Method::POST, "/orders/batch").await, submit);
        assert_eq!(port(&clone, Method::POST, "/orders/remove").await, cancel);
        assert_eq!(
            port(&clone, Method::GET, "/markets/123/orderbook").await,
            query
        );
        assert_eq!(port(&clone, Method::GET, "/account").await, query);
        let mut h = HeaderMap::new();
        h.insert("ratelimit", r#""rpm";r=20;t=60"#.parse().unwrap());
        rest.limits.observe(Route::TradingRead, &h, false).unwrap();
        assert!(!clone.limits.allows(Route::Submit));
        assert!(!clone.limits.allows(Route::TradingRead));
        assert!(clone.limits.allows(Route::Cancel));

        let mut maker = PredictRest::mock(rest.base.clone());
        let mut config = PredictExecutionConfig::default();
        config.http.submit_connections = 2;
        config.http.cancel_connections = 1;
        config.http.order_query_connections = 1;
        config.http.general_query_connections = 1;
        maker.enable_maker_http(&config).unwrap();
        seen.lock().unwrap().clear();
        maker.warmup().await;
        let warm = std::mem::take(&mut *seen.lock().unwrap());
        assert_eq!(warm.len(), 4);
        assert!(
            warm.iter()
                .all(|(m, p, _)| *m == Method::GET && p == "/v1/account")
        );
        let ports: BTreeSet<_> = warm.into_iter().map(|(_, _, port)| port).collect();
        assert_eq!(ports.len(), 4);
        let a = port(&maker, Method::POST, "/orders").await;
        let b = port(&maker, Method::POST, "/orders").await;
        assert_eq!(a, port(&maker.clone(), Method::POST, "/orders").await);
        let c = port(&maker, Method::POST, "/orders/remove").await;
        let d = port(&maker, Method::GET, "/orders/matches").await;
        assert_eq!(d, port(&maker, Method::GET, "/orders/123").await);
        assert_eq!(ports, BTreeSet::from([a, b, c, d]));
        let general = port(&maker, Method::GET, "/account").await;
        assert!(!ports.contains(&general));
        assert_eq!(general, port(&maker, Method::GET, "/markets/123").await);
        assert_eq!(
            general,
            port(&maker, Method::GET, "/markets/123/orderbook").await
        );
        server.abort();
    }

    #[tokio::test]
    async fn book_freshness_uses_response_receipt_and_limits_request_time() {
        let hits = Arc::new(AtomicUsize::new(0));
        let source_ms = pm_market_data::time::now_ns() / 1_000_000 - 60_000;
        let app = Router::new()
            .route(
                "/v1/markets/123/orderbook",
                get(move |State(hits): State<Arc<AtomicUsize>>| async move {
                    let index = hits.fetch_add(1, Ordering::SeqCst);
                    if index == 2 {
                        tokio::time::sleep(Duration::from_millis(1_100)).await;
                    }
                    let update = if index == 1 {
                        source_ms + 120_000
                    } else {
                        source_ms
                    };
                    Json(json!({"success":true,"data":{"marketId":123,
                    "updateTimestampMs":update,"asks":[[0.4,5]],"bids":[[0.35,5]]}}))
                }),
            )
            .with_state(hits.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest = PredictRest::mock(format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for offset_ms in [0, 120_000] {
            let started_ns = pm_market_data::time::now_ns();
            let book = rest
                .book(123, 56, pm_contracts::Outcome::Yes)
                .await
                .unwrap();
            assert_eq!(book.source_update_ns, (source_ms + offset_ms) * 1_000_000);
            assert!(book.timestamp_ns >= started_ns);
            assert!(book.timestamp_ns <= pm_market_data::time::now_ns());
        }
        let error = rest
            .book(123, 56, pm_contracts::Outcome::Yes)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("freshness limit"));
        assert_eq!(hits.load(Ordering::SeqCst), 3);
        server.abort();
    }

    fn hash() -> String {
        format!("0x{}", "ab".repeat(32))
    }
    fn remote(status: &str) -> Value {
        json!({"id":"1","marketId":123,"amount":"10000000000000000000",
            "amountFilled":"0","status":status,"order":{"hash":hash(),"maker":ADDRESS,"signer":ADDRESS,"tokenId":"123","side":0,"makerAmount":"4000000000000000000","takerAmount":"10000000000000000000"}})
    }

    fn signed() -> SignedOrder {
        use pm_nautilus::venue::predict::orders::ExecutionMarket;
        let response = json!({"id":123,"tradingStatus":"OPEN","feeRateBps":200,"isNegRisk":false,
            "isYieldBearing":false,"decimalPrecision":2,"outcomes":[{"indexSet":1,"onChainId":"123"},{"indexSet":2,"onChainId":"456"}]});
        let market = ExecutionMarket::from_response(
            &response,
            123,
            97,
            ["yes".into(), "no".into()],
            1_000_000_000,
            60_000_000_000,
        )
        .unwrap();
        let intent=serde_json::from_value(json!({"market_id":"123","instrument_id":"yes","outcome":"YES","side":"BUY",
            "order_kind":"LIMIT","time_in_force":"GTC","quantity":10.0,"quantity_unit":"BASE","limit_price":0.4,
            "post_only":false,"position_effect":"OPEN_OR_INCREASE","valid_until_ns":null,"reason":"fixture"})).unwrap();
        let signer = EoaSigner::new(&format!("{:064x}", 1), ADDRESS).unwrap();
        let order = market
            .build_order(
                &intent,
                signer.address(),
                "123".parse().unwrap(),
                "0".parse().unwrap(),
                1_000_000_000,
                None,
                0,
            )
            .unwrap();
        signer.sign(&order).unwrap()
    }

    #[tokio::test]
    async fn http_submit_does_not_retry_rejections_or_unknown_responses() {
        // 分段观测开启时，其他并行测试也会向进程级订阅发送事件。
        let (_subscription, observations) = telemetry::subscribe(16_384).unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let app=Router::new().route("/v1/orders",post(|State(hits):State<Arc<AtomicUsize>>,Json(body):Json<Value>|async move {
            let n=hits.fetch_add(1,Ordering::SeqCst);
            assert!(body["data"]["order"]["expiration"].is_number());
            assert_eq!(body["data"]["strategy"],"LIMIT");
            if n == 6 { tokio::time::sleep(Duration::from_secs(2)).await; }
            let code=[201,400,401,429,500,201,201][n];
            let body=if n==0 {json!({"success":true,"data":{"code":"OK","orderId":"123","orderHash":body["data"]["order"]["hash"],"removalLockedUntil":"2026-11-07T12:00:00.150Z"}})}
                else if n==5 {json!({"success":true,"data":{"code":"OK","orderId":"123","orderHash":"mismatch"}})}
                else {json!({"success":false,"code":code,"error":"fixture_error","message":"must not reach events"})};
            (StatusCode::from_u16(code).unwrap(),Json(body))
        })).with_state(hits.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest = PredictRest {
            submit_client: Client::builder()
                .timeout(Duration::from_secs(1))
                .build()
                .unwrap(),
            ..PredictRest::mock(format!("http://{}", listener.local_addr().unwrap()))
        };
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let signed = signed();
        let identity = OrderIdentity {
            client_order_id: "client-1".into(),
            order_hash: signed.hash.to_string(),
        };
        let expected = [
            Submission::Received {
                order_id: "123".into(),
                venue_details: std::collections::BTreeMap::from([(
                    "removalLockedUntil".into(),
                    json!("2026-11-07T12:00:00.150Z"),
                )]),
            },
            Submission::Rejected {
                reason: "predict_validation".into(),
            },
            Submission::Rejected {
                reason: "predict_authentication".into(),
            },
            Submission::Rejected {
                reason: "predict_rate_limit".into(),
            },
            Submission::Unknown,
            Submission::Unknown,
            Submission::Unknown,
        ];
        for expected in expected {
            let mut actual = with_input(
                Some(telemetry::Stamp::now().mono_ns.saturating_sub(1000)),
                rest.submit(&identity, &signed),
            )
            .await
            .unwrap();
            if let Submission::Received { venue_details, .. } = &mut actual {
                assert!(
                    chrono::DateTime::parse_from_rfc2822(
                        venue_details.remove("httpDate").unwrap().as_str().unwrap()
                    )
                    .is_ok()
                );
            }
            assert_eq!(actual, expected);
            if let Submission::Rejected { reason } = &actual
                && reason == "predict_rate_limit"
            {
                assert!(!rest.limits.allows(Route::Submit));
                tokio::time::sleep(Duration::from_secs(1)).await;
                assert!(rest.limits.allows(Route::Submit));
            }
        }
        assert_eq!(hits.load(Ordering::SeqCst), 7);
        server.abort();
        server.await.ok();
        assert_eq!(
            rest.submit(&identity, &signed).await.unwrap(),
            Submission::Unknown
        );
        assert_eq!(hits.load(Ordering::SeqCst), 7);
        let invalid = OrderIdentity {
            client_order_id: "bad identity".into(),
            order_hash: identity.order_hash.clone(),
        };
        assert!(rest.submit(&invalid, &signed).await.is_err());
        let observations: Vec<_> = observations.try_iter().collect();
        if telemetry::diagnostic_enabled() {
            let lock = observations
                .iter()
                .find_map(|o| match o {
                    telemetry::Observation::Diagnostic(d)
                        if d.scope == "predict_submit"
                            && d.id == identity.client_order_id
                            && d.stage == "removal_locked_until" =>
                    {
                        Some(d)
                    }
                    _ => None,
                })
                .unwrap();
            assert_eq!(lock.value.as_deref(), Some("\"2026-11-07T12:00:00.150Z\""));
        }
        let facts: Vec<_> = observations
            .into_iter()
            .filter_map(|o| match o {
                telemetry::Observation::Fact(f)
                    if f.venue_order_id == identity.order_hash && f.operation == "submit" =>
                {
                    Some(f)
                }
                _ => None,
            })
            .collect();
        let starts: Vec<_> = facts.iter().filter(|f| f.stage == "http_start").collect();
        assert_eq!(starts.len(), 8);
        assert!(starts[..7].iter().all(|f| f.local_to_post_ns.is_some()));
        assert!(
            starts
                .iter()
                .all(|f| f.venue_order_id == identity.order_hash && f.operation == "submit")
        );
        for start in starts {
            let end = facts
                .iter()
                .find(|f| f.stage == "http_end" && f.request_id == start.request_id)
                .unwrap();
            assert!(end.stamp.mono_ns >= start.stamp.mono_ns);
            assert!(end.duration_ns.is_some());
            if telemetry::diagnostic_enabled() && end.outcome == Some("response") {
                let headers = facts
                    .iter()
                    .find(|f| f.stage == "http_headers" && f.request_id == start.request_id)
                    .unwrap();
                let body = facts
                    .iter()
                    .find(|f| f.stage == "http_body" && f.request_id == start.request_id)
                    .unwrap();
                assert!(start.stamp.mono_ns <= headers.stamp.mono_ns);
                assert!(headers.stamp.mono_ns <= body.stamp.mono_ns);
                assert!(body.stamp.mono_ns <= end.stamp.mono_ns);
            }
            assert!(
                facts
                    .iter()
                    .any(|f| f.stage == "http_result" && f.request_id == start.request_id)
            );
        }
        let serialized = serde_json::to_string(&facts).unwrap();
        assert!(!serialized.contains("must not reach events"));
        assert!(!serialized.contains("signature"));
    }

    #[tokio::test]
    async fn http_removal_distinguishes_removed_noop_lock_and_unknown() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                "/v1/orders/remove",
                post(
                    |State(hits): State<Arc<AtomicUsize>>, Json(body): Json<Value>| async move {
                        assert_eq!(body, json!({"data":{"ids":["123"]}}));
                        let n = hits.fetch_add(1, Ordering::SeqCst);
                        let mut result =
                            json!({"success":true,"removed":[],"noop":[],"rejected":[]});
                        if n < 3 {
                            result[["removed", "noop", "rejected"][n]] = json!(["123"]);
                        }
                        Json(result)
                    },
                ),
            )
            .with_state(hits.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest = PredictRest::mock(format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for expected in [
            Removal::Removed,
            Removal::Noop,
            Removal::Locked,
            Removal::Unknown,
        ] {
            assert_eq!(rest.remove("123").await.unwrap(), expected);
        }
        server.abort();
    }

    #[test]
    fn batch_never_releases_on_duplicate_malformed_or_reordered_results() {
        let hashes = vec![hash(), format!("0x{}", "01".repeat(32))];
        let mut body = json!({"success":true,"data":[
            {"status":"CREATED","orderHash":hashes[0],"orderId":"123","removalLockedUntil":"2026-12-10T03:00:01Z"},
            {"status":"DUPLICATE","orderId":"456"}],"_httpDate":"Thu, 10 Dec 2026 03:00:00 GMT"});
        let results = classify_batch(StatusCode::OK, &body, &hashes);
        assert!(
            matches!(&results[0], Submission::Received{venue_details,..} if removal_delay_ns(venue_details)==Some(1_000_000_000))
        );
        assert_eq!(results[1], Submission::Unknown);
        body["data"][0]["orderHash"] = hashes[1].clone().into();
        assert_eq!(
            classify_batch(StatusCode::OK, &body, &hashes),
            vec![Submission::Unknown; 2]
        );
        body["data"].as_array_mut().unwrap().pop();
        assert_eq!(
            classify_batch(StatusCode::OK, &body, &hashes),
            vec![Submission::Unknown; 2]
        );
    }

    #[test]
    fn response_contract_distinguishes_accepted_rejected_and_unknown() {
        let h = hash();
        assert_eq!(
            classify_submission(
                StatusCode::CREATED,
                &json!({"success":true,"data":{"code":"OK","orderId":"123","orderHash":h}}),
                &h
            ),
            Submission::Received {
                order_id: "123".into(),
                venue_details: Default::default()
            }
        );
        for (code, reason) in [
            (400, "validation"),
            (401, "authentication"),
            (403, "authentication"),
            (429, "rate_limit"),
        ] {
            assert_eq!(
                classify_submission(
                    StatusCode::from_u16(code).unwrap(),
                    &json!({"success":false,"code":code,"message":"secret echoed"}),
                    &h
                ),
                Submission::Rejected {
                    reason: format!("predict_{reason}")
                }
            );
        }
        assert_eq!(
            classify_submission(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"success":false,"code":500}),
                &h
            ),
            Submission::Unknown
        );
        assert_eq!(
            classify_submission(
                StatusCode::CREATED,
                &json!({"success":true,"data":{"orderId":"1","orderHash":"wrong"}}),
                &h
            ),
            Submission::Unknown
        );
        assert_eq!(
            Reconciliation::from_order(RemoteOrder::parse(remote("INVALIDATED")).unwrap()),
            Reconciliation::Rejected(RemoteOrder::parse(remote("INVALIDATED")).unwrap())
        );
        assert!(RemoteOrder::parse(remote("UNRECOGNIZED")).is_err());
        assert!(!format!("{:?}", secret_header("secret-value").unwrap()).contains("secret-value"));
    }

    #[test]
    fn rejection_diagnostics_keep_only_official_codes() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../../pm-nautilus/tests/fixtures/predict/execution-openapi.json"
        ))
        .unwrap();
        for code in schema["components"]["schemas"]["ErrorCode"]["enum"]
            .as_array()
            .unwrap()
        {
            let body = json!({"success":false,"code":400,"error":code,"message":"private-key jwt signature"});
            assert_eq!(
                classify_submission(StatusCode::BAD_REQUEST, &body, &hash()),
                Submission::Rejected {
                    reason: format!("predict_validation:{}", code.as_str().unwrap())
                }
            );
            assert_eq!(
                classify_submission(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &json!({"success":false,"code":503,"error":code}),
                    &hash()
                ),
                Submission::Unknown
            );
        }
        for untrusted in [
            "secret-value",
            "create_order_secret_value",
            "unauthorized\nsecret",
        ] {
            assert_eq!(
                classify_submission(
                    StatusCode::BAD_REQUEST,
                    &json!({"success":false,"code":400,"error":untrusted,"message":"secret"}),
                    &hash()
                ),
                Submission::Rejected {
                    reason: "predict_validation".into()
                }
            );
        }
    }

    #[tokio::test]
    async fn http_auth_pagination_and_unknown_reconciliation_use_documented_routes() {
        let hits = Arc::new(AtomicUsize::new(0));
        let app=Router::new()
            .route("/v1/auth/message",get(||async{Json(json!({"success":true,"data":{"message":"Please sign this message to log in. Fixture"}}))}))
            .route("/v1/auth",post(|Json(body):Json<Value>|async move {
                assert_eq!(body["signer"],ADDRESS); assert!(body["signature"].as_str().unwrap().starts_with("0x"));
                Json(json!({"success":true,"data":{"token":"fixture-token"}}))
            }))
            .route("/v1/orders/{hash}",get(|State(hits):State<Arc<AtomicUsize>>|async move {
                let n=hits.fetch_add(1,Ordering::SeqCst);
                if n<=1 {(StatusCode::OK,Json(json!({"success":true,"data":remote(if n==0 {"OPEN"}else{"INVALIDATED"})}))).into_response()}
                else {(StatusCode::NOT_FOUND,Json(json!({"success":false,"error":"not_found","code":404}))).into_response()}
            }))
            .route("/v1/orders",get(|headers:HeaderMap|async move {
                assert_eq!(headers["authorization"],"Bearer fixture-token");
                Json(json!({"success":true,"data":[]}))
            })).with_state(hits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut rest = PredictRest::mock(base);
        let wallet = super::super::wallet::tests::wallet(false);
        rest.authenticate(&wallet).await.unwrap();
        let id = OrderIdentity {
            client_order_id: "fixture-1".into(),
            order_hash: hash(),
        };
        assert!(matches!(
            rest.reconcile(&id).await.unwrap(),
            Reconciliation::Accepted(_)
        ));
        assert!(matches!(
            rest.reconcile(&id).await.unwrap(),
            Reconciliation::Rejected(_)
        ));
        assert_eq!(rest.reconcile(&id).await.unwrap(), Reconciliation::Absent);
        server.abort();
    }
}
