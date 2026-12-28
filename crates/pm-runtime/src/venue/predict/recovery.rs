use std::time::{Duration, Instant};

#[derive(Debug)]
pub(crate) struct Retryable {
    pub retry_after: Option<Duration>,
}
impl std::fmt::Display for Retryable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Predict service temporarily unavailable")
    }
}
impl std::error::Error for Retryable {}

pub(crate) fn transport(error: reqwest::Error) -> anyhow::Error {
    if error.is_timeout() || error.is_connect() || error.is_body() || error.is_request() {
        Retryable { retry_after: None }.into()
    } else {
        anyhow::anyhow!("Predict HTTP protocol failed")
    }
}

pub(crate) fn response(error: reqwest::Error) -> anyhow::Error {
    if error.is_timeout() || error.is_body() {
        transport(error)
    } else {
        anyhow::anyhow!("Predict HTTP response schema invalid")
    }
}

pub(super) fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.parse::<u64>().ok().or_else(|| {
                chrono::DateTime::parse_from_rfc2822(v).ok().map(|date| {
                    date.timestamp()
                        .saturating_sub(chrono::Utc::now().timestamp())
                        .max(0) as u64
                })
            })
        })
        .map(Duration::from_secs)
        .filter(|delay| Instant::now().checked_add(*delay).is_some())
}

pub(crate) fn check_status(response: &reqwest::Response) -> anyhow::Result<()> {
    let code = response.status().as_u16();
    if code == 429 || matches!(code, 500 | 502 | 503 | 504) {
        return Err(Retryable {
            retry_after: retry_after(response.headers()),
        }
        .into());
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Backoff {
    failures: u32,
    next: Option<Instant>,
}
impl Backoff {
    pub fn due(&self) -> bool {
        self.next.is_none_or(|next| Instant::now() >= next)
    }
    pub fn reset(&mut self) {
        *self = Self::default();
    }
    pub fn defer_stale_read(&mut self) {
        // 订单流持续变化时不在每次 poll 立即重新发起整轮对账。
        self.next = Some(Instant::now() + Duration::from_millis(500));
    }
    pub fn fail(&mut self, error: &Retryable) {
        let delay = Duration::from_secs((2u64 << self.failures.min(4)).min(30))
            .max(error.retry_after.unwrap_or_default());
        self.next = Instant::now().checked_add(delay);
        self.failures = self.failures.saturating_add(1);
    }
}

use super::{
    account::{Account, integer, parse_positions, terminal},
    execution_state::{
        ChainRecord, OrderDetails, PredictExecutionState, RecoveryStatus, TransactionStatus,
    },
    rest::{Lookup, PredictRest, RemoteOrder},
    rpc::PredictRpc,
    settlement::{Phase, TERMINAL_FACT_CONFLICT},
};
use alloy_primitives::{Address, U256};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};

pub(crate) struct ReadRequest {
    after_ms: Option<i64>,
    baseline_collateral: Option<U256>,
    hashes: HashSet<String>,
    disputed: HashMap<String, (String, OrderDetails)>,

    transactions: Vec<ChainRecord>,
    inventory: super::inventory::InventoryRequest,
    observed: BTreeMap<String, RemoteOrder>,
}
pub(crate) struct ReadSnapshot {
    pub open: Vec<RemoteOrder>,
    pub positions: HashMap<String, U256>,
    pub matches: Vec<Value>,
    pub remote: BTreeMap<String, Option<RemoteOrder>>,
    pub approvals: Vec<ChainRecord>,
    pub collateral: U256,
    pub pending: bool,
    pub proof: Option<super::inventory::InventoryProof>,
    pub failed: Vec<(String, String)>,
    pub external_gross: BTreeMap<String, U256>,
    pub external_unverified: bool,
}
impl ReadRequest {
    pub fn new(account: &Account, state: &PredictExecutionState) -> Result<Self> {
        let mut hashes = HashSet::new();
        let mut disputed = HashMap::new();
        let mut after_ms = account.matches_after_ms(state);
        let since = after_ms.unwrap_or_default().saturating_mul(1_000_000);
        if account.stream_fill_recovery_required {
            hashes.extend(
                state
                    .gap_checks
                    .iter()
                    .filter(|hash| {
                        state.record_by_hash(hash).is_none_or(|r| {
                            r.updated_at_ns >= since
                                || !account.baseline_verified
                                || r.details.as_ref().is_none_or(|d| d.pending_cancel)
                        })
                    })
                    .cloned(),
            );
            hashes.extend(
                account
                    .unresolved_orders
                    .keys()
                    .filter(|h| state.by_hash.contains(h))
                    .cloned(),
            );
        }
        for r in state.recovery_records(
            account.updated_at_ns == 0,
            account.stream_fill_recovery_required,
        ) {
            let Some(hash) = &r.order_hash else { continue };
            let hash = hash.to_ascii_lowercase();

            let needs = r.needs_match_recovery(state.session_id);
            // 已核实且早于断线回溯窗口的终态不逐笔 GET；新 matches 仍可按哈希追加。
            let settled_before_gap = account.baseline_verified
                && r.updated_at_ns < since
                && r.details.as_ref().is_some_and(|d| {
                    !d.pending_cancel
                        && !d.settlements.is_empty()
                        && d.settlements
                            .values()
                            .all(|e| e.evidence.verified == Some(e.phase))
                });
            if account.updated_at_ns == 0
                || (account.stream_fill_recovery_required && !settled_before_gap)
                || !terminal(r.status)
                || needs
            {
                // 复核的是整单累计成交量，增量窗口必须覆盖这笔订单的历史成交。
                if (account.stream_fill_recovery_required || needs)
                    && let Some(after) = &mut after_ms
                    && let Some(d) = &r.details
                    && d.filled_wei != "0"
                {
                    *after = (*after).min((d.created_at_ns / 1_000_000 - 60_000).max(0));
                }
                if let Some(d) = &r.details
                    && d.intent.post_only
                    && ((r.status == RecoveryStatus::Canceled
                        && d.verification_required.as_deref() == Some(TERMINAL_FACT_CONFLICT)
                        && d.settlements.len() == d.applied_settlement_ids.len() + 1)
                        || (r.status == RecoveryStatus::Filled
                            && d.applied_settlement_ids.is_empty()
                            && d.settlements.len() <= 2))
                    && let Some((id, _)) = d.settlements.iter().find(|(_, e)| {
                        e.phase == Phase::Provisional
                            && e.evidence.verified.is_none()
                            && e.evidence.reported_terminal != Some(Phase::Confirmed)
                            && e.evidence.quarantine.as_deref() == Some(TERMINAL_FACT_CONFLICT)
                    })
                {
                    disputed.insert(hash.clone(), (id.clone(), d.clone()));
                }
                hashes.insert(hash);
            }
        }
        let observed: BTreeMap<_, _> = account
            .orders
            .iter()
            .filter(|(hash, _)| !state.by_hash.contains(hash))
            .map(|(hash, order)| (hash.clone(), order.clone()))
            .collect();
        hashes.extend(observed.keys().cloned());
        hashes.extend(account.external_signals.keys().cloned());
        Ok(Self {
            after_ms,
            baseline_collateral: account.baseline_verified.then_some(account.collateral),
            hashes,
            disputed,
            transactions: state
                .transactions()
                .values()
                .filter(|r| {
                    matches!(
                        r.status,
                        TransactionStatus::Unknown | TransactionStatus::Submitted
                    )
                })
                .cloned()
                .collect(),
            inventory: super::inventory::InventoryRequest::new(account, state)?,
            observed,
        })
    }

    pub async fn read(
        mut self,
        rest: PredictRest,
        rpc: PredictRpc,
        wallet: Address,
    ) -> Result<ReadSnapshot> {
        self.inventory.prepare_markets()?;
        ensure!(
            rest.account_address()
                .await?
                .eq_ignore_ascii_case(&wallet.to_string()),
            "Predict authenticated account mismatch"
        );
        let mut open = rest.open_orders().await?;
        let raw_positions = rest.positions().await?;
        let positions = parse_positions(&raw_positions)?;
        let matches = rest
            .matches(&wallet.to_checksum(None), self.after_ms)
            .await?;
        let mut pending = false;
        for row in &matches {
            for party in row["makers"]
                .as_array()
                .into_iter()
                .flatten()
                .chain(std::iter::once(&row["taker"]))
            {
                if let Some(hash) = party["hash"].as_str() {
                    let hash = hash.to_ascii_lowercase();
                    if self.inventory.known.contains(&hash) {
                        self.hashes.insert(hash);
                    }
                }
            }
        }
        let mut failed = Vec::new();
        let mut remote = BTreeMap::new();
        for hash in self.hashes {
            let found =
                if let Some(order) = open.iter().find(|o| o.hash().eq_ignore_ascii_case(&hash)) {
                    Some(order.clone())
                } else {
                    match rest.order(&hash).await? {
                        Lookup::Found(order) => {
                            if self.inventory.known.contains(&hash) && order.status == "OPEN" {
                                open.push(order.clone());
                            }
                            Some(order)
                        }
                        Lookup::Absent => None,
                    }
                };
            // 撤单回执和成交索引都可能早于最终结算。仅已封盘且链上兑付已确定后才更正。
            if let Some((id, details)) = self.disputed.remove(&hash)
                && let Some(order) = &found
                && !matches.iter().any(|row| row["settlementId"] == id)
                && super::account::can_reverse_disputed_fill(&matches, &hash, &details, order, &id)?
                && resolved_market(&rest, &rpc, order).await?
            {
                failed.push((hash.clone(), id));
            }
            remote.insert(hash, found);
        }
        for order in open
            .iter()
            .chain(remote.values().filter_map(Option::as_ref))
        {
            ensure!(
                order.maker().eq_ignore_ascii_case(&wallet.to_string()),
                "Predict recovered order account mismatch"
            );
        }
        for (hash, old) in self.observed {
            if let Some(order) = remote.get(&hash).and_then(Option::as_ref) {
                ensure!(
                    order.id == old.id
                        && order.maker() == old.maker()
                        && order.signer() == old.signer()
                        && order.token_id() == old.token_id()
                        && order.side() == old.side()
                        && order.market_id == old.market_id
                        && order.amount == old.amount
                        && order.maker_amount() == old.maker_amount()
                        && order.taker_amount() == old.taker_amount(),
                    "Predict observed external order identity changed"
                );
            }
            if open.iter().any(|o| o.hash().eq_ignore_ascii_case(&hash)) {
                continue;
            }
            match remote.get(&hash).and_then(Option::as_ref) {
                Some(order) if order.status == "OPEN" => open.push(order.clone()),
                Some(_) => {}
                None => {
                    open.push(old);
                    pending = true;
                }
            }
        }
        for hash in self.inventory.signal_hashes() {
            if remote.get(hash).is_none_or(Option::is_none) {
                pending = true;
            }
        }
        let mut external_gross = BTreeMap::new();
        for order in open
            .iter()
            .chain(remote.values().filter_map(Option::as_ref))
        {
            let hash = order.hash().to_ascii_lowercase();
            if !self.inventory.known.contains(&hash) {
                external_gross.insert(hash, integer(&order.amount_filled)?);
            }
        }
        let external_unverified = self.inventory.needs_external_proof(&external_gross);
        let mut approvals = Vec::new();
        for mut record in self.transactions {
            record.status = rpc.transaction_status(&record.hash).await?;
            approvals.push(record);
        }
        let collateral = match tokio::time::timeout(
            std::time::Duration::from_secs(3),
            rpc.collateral_balance(wallet),
        )
        .await
        {
            Ok(Ok(balance)) => balance,
            Ok(Err(error)) if error.downcast_ref::<Retryable>().is_none() => return Err(error),
            _ => {
                let balance = self
                    .baseline_collateral
                    .context("Predict initial collateral baseline unavailable")?;
                tracing::warn!(target: "predict_execution", rpc_pending = true, "collateral reconciliation deferred");
                balance
            }
        };
        let mut snapshot = ReadSnapshot {
            open,
            positions,
            matches,
            remote,
            approvals,
            collateral,
            pending,
            proof: None,
            failed,
            external_gross,
            external_unverified,
        };
        let proof = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            self.inventory
                .read(&snapshot, &raw_positions, &rest, &rpc, wallet),
        )
        .await;
        snapshot.proof = match proof {
            Ok(Ok(proof)) => proof,
            Ok(Err(ref error))
                if self.baseline_collateral.is_some()
                    && error.downcast_ref::<Retryable>().is_some() =>
            {
                tracing::warn!(target: "predict_execution", rpc_pending = true, "inventory reconciliation deferred");
                None
            }
            Ok(Err(error)) => return Err(error),
            Err(_) if self.baseline_collateral.is_some() => {
                tracing::warn!(target: "predict_execution", rpc_pending = true, "inventory reconciliation timed out");
                None
            }
            Err(_) => return Err(Retryable { retry_after: None }.into()),
        };
        if snapshot.external_unverified && snapshot.proof.is_none() {
            snapshot.pending = true;
        }
        Ok(snapshot)
    }
}

async fn resolved_market(
    rest: &PredictRest,
    rpc: &PredictRpc,
    order: &RemoteOrder,
) -> Result<bool> {
    let Some(market) = rest.inventory_market(order.market_id).await? else {
        return Ok(false);
    };
    if market["id"].as_u64() != Some(order.market_id)
        || market["status"] != "RESOLVED"
        || market["tradingStatus"] != "CLOSED"
        || !market["outcomes"].as_array().is_some_and(|v| {
            v.len() == 2
                && v.iter()
                    .filter(|o| o["onChainId"] == order.token_id())
                    .count()
                    == 1
        })
    {
        return Ok(false);
    }
    let (Some(neg), Some(yield_bearing), Some(condition)) = (
        market["isNegRisk"].as_bool(),
        market["isYieldBearing"].as_bool(),
        market["conditionId"].as_str().and_then(|s| s.parse().ok()),
    ) else {
        return Ok(false);
    };
    let contract =
        pm_nautilus::venue::predict::chain::conditional_tokens(rpc.chain_id(), neg, yield_bearing)?;
    let block = rpc.confirmed_block().await?;
    Ok(rpc.resolved_at(contract, condition, &block).await? && rpc.canonical(&block).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn backoff_caps_and_honors_retry_after() {
        let mut b = Backoff::default();
        for _ in 0..20 {
            b.fail(&Retryable { retry_after: None });
        }
        assert!(b.next.unwrap().duration_since(Instant::now()) <= Duration::from_secs(30));
        b.fail(&Retryable {
            retry_after: Some(Duration::from_secs(90)),
        });
        assert!(b.next.unwrap().duration_since(Instant::now()) > Duration::from_secs(89));
        assert!(!b.due());
        b.reset();
        assert!(b.due());
    }

    #[tokio::test]
    async fn interrupted_response_headers_are_retryable() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest = PredictRest::mock(format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let mut used = 0;
            while !request[..used].windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut request[used..]).await.unwrap();
                assert!(n > 0, "incomplete HTTP request headers");
                used += n;
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n")
                .await
                .unwrap();
            stream.shutdown().await.unwrap();
        });
        let error = rest.account_address().await.unwrap_err();
        server.await.unwrap();
        assert!(error.downcast_ref::<Retryable>().is_some(), "{error:#}");
    }

    #[tokio::test]
    async fn html_error_status_is_retryable_but_success_schema_is_fatal() {
        use axum::{Router, http::StatusCode, routing::get};
        for code in [429, 503, 200] {
            let app = Router::new().route(
                "/v1/account",
                get(move || async move {
                    (
                        StatusCode::from_u16(code).unwrap(),
                        [("Retry-After", "75")],
                        "<html>unavailable</html>",
                    )
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let rest = PredictRest::mock(format!("http://{}", listener.local_addr().unwrap()));
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let error = rest.account_address().await.unwrap_err();
            if code == 200 {
                assert!(error.downcast_ref::<Retryable>().is_none());
            } else {
                assert_eq!(
                    error.downcast_ref::<Retryable>().unwrap().retry_after,
                    Some(Duration::from_secs(75))
                );
            }
            server.abort();
        }
    }
}
