use super::super::{
    account::{apply_remote, integer},
    account_stream::WalletEvent,
    execution_state::{OrderDetails, PredictRecoveryRecord},
    http_pool::Lease,
    rest::{Lookup, MAX_REMOVALS, Submission},
};
use super::*;
use pm_contracts::{ExecutionCommandUpdate, OrderEventStatus, Validate};
use pm_nautilus::venue::predict::orders::{MarketBook, PreparedOrder, SignedOrder};
use std::sync::Arc;

fn managed_quote(intent: &TradeIntent) -> bool {
    intent.post_only || (intent.order_kind == OrderKind::Market && intent.limit_price.is_some())
}

fn maker_quote(intent: &TradeIntent) -> bool {
    intent.post_only && intent.reason == pm_strategies::SYMMETRIC_MAKER_V2
}

const MAX_REQUESTS: usize = 32;
const COMMAND_CAPACITY: usize = 2 * MAX_REMOVALS;
const INVALID_ORDER: &str = "preparation_expired_or_invalid";

pub(super) enum CancelGate {
    InFlight(Instant, Option<Box<WalletEvent>>),
    Verifying { at: Instant },
    Checking,
    Reconcile(Instant),
    RetryAt(Instant),
}

fn retry_at(from: Instant, interval_ms: u64, attempt: u64) -> Instant {
    let delay = interval_ms.saturating_mul(1 << attempt.saturating_sub(1).min(6));
    from + Duration::from_millis(delay.min(interval_ms.max(5_000)))
}

#[cfg(test)]
#[path = "requests_tests.rs"]
mod tests;

pub(super) struct Prepared {
    instrument: Option<Arc<PredictMarket>>,
    metadata: ExecutionMarket,
    order: PreparedOrder,
    steps: Vec<chain::Approval>,
    capacities: Vec<(chain::Approval, U256)>,
    book: Option<MarketBook>,
    input_received: Option<u64>,
}

struct ReadyQuote {
    intent: TradeIntent,
    context: MarketContext,
    prepared: Prepared,
}

#[derive(Default)]
pub(super) struct LadderQueue {
    ready: BTreeMap<String, ReadyQuote>,
    market_reads: BTreeMap<String, std::sync::Weak<tokio::sync::OnceCell<serde_json::Value>>>,
    pub(super) updates: Vec<OrderUpdate>,
}

pub(super) enum Response {
    Warmed,
    AuthMessage(Result<String>),
    Authenticated(Result<PredictRest>),
    Prepared {
        id: String,
        intent: TradeIntent,
        context: MarketContext,
        result: Result<Prepared>,
    },
    Submitted(Vec<(OrderIdentity, Submission)>),
    Cancelled {
        received: Instant,
        commands: Vec<ExecutionCommandUpdate>,
        result: Result<Vec<super::super::rest::Removal>>,
    },
    CancelChecked {
        id: String,
        session: i64,
        updated_at: i64,
        result: Result<Lookup>,
    },
    Market {
        instrument: Arc<PredictMarket>,
        result: Result<ExecutionMarket>,
        capacities: Vec<(chain::Approval, U256)>,
    },
    ApprovalReady {
        id: String,
        intent: TradeIntent,
        step: chain::Approval,
        required: U256,
        result: Result<(u64, u128, u64)>,
    },
    ApprovalSent {
        id: String,
        intent: TradeIntent,
        record: super::super::execution_state::ChainRecord,
        result: Result<super::super::execution_state::TransactionStatus>,
    },
}

impl Session {
    pub(crate) fn maintain_http(&mut self) {
        if !self.closing
            && self.requests.len() < MAX_REQUESTS / 2
            && !self.has_prepared_quotes()
            && self.rest.limits.allows(Route::Other)
            && let Some(slot) = self
                .rest
                .pools
                .as_ref()
                .and_then(|p| p.next_probe(Instant::now()))
        {
            let rest = self.rest.clone();
            self.requests.spawn(async move {
                rest.probe(slot).await;
                Response::Warmed
            });
        }
    }

    pub(super) fn start_reauthentication(&mut self) {
        if self.reauth_attempted || self.requests.len() >= MAX_REQUESTS {
            return;
        }
        self.reauth_attempted = true;
        self.account.freeze();
        let rest = self.rest.clone();
        self.requests
            .spawn(async move { Response::AuthMessage(rest.auth_message().await) });
    }

    fn chain_id(&self) -> u64 {
        self.rpc.chain_id()
    }

    fn deny(&mut self, id: &str, intent: &TradeIntent, reason: &str) -> Result<OrderUpdate> {
        let now = pm_market_data::time::now_ns();
        let update = OrderUpdate {
            market_id: intent.market_id.clone(),
            instrument_id: intent.instrument_id.clone(),
            client_order_id: id.into(),
            status: OrderEventStatus::Denied,
            ts_event_ns: now,
            ts_init_ns: now,
            filled_quantity: 0.,
            fill_correction: None,
            average_fill_price: None,
            reason: reason.into(),
        };
        self.assembly
            .state
            .append(&super::super::execution_state::PredictRecoveryRecord {
                schema_version: 1,
                updated_at_ns: now,
                client_order_id: id.into(),
                order_hash: None,
                status: super::super::execution_state::RecoveryStatus::Rejected,
                details: Some(super::super::execution_state::OrderDetails {
                    execution_evidence: Default::default(),
                    submitted_session: self.assembly.state.session_id,
                    approval_scope: vec![],
                    verification_required: None,
                    intent: intent.clone(),
                    token_id: "0".into(),
                    maker_amount: "0".into(),
                    taker_amount: "0".into(),
                    created_at_ns: now,
                    order_id: None,
                    filled_wei: "0".into(),
                    net_filled_wei: "0".into(),
                    applied_settlement_ids: vec![],
                    fee_rate_bps: None,
                    settlements: Default::default(),
                    order_status: OrderEventStatus::Denied,
                    pending_cancel: false,
                    rejection_reason: Some(reason.into()),
                }),
            })?;
        Ok(update)
    }

    /// 返回本地 ticket；业务 ACK 与 HTTP 结果由 poll 消费。
    pub fn start_submit(
        &mut self,
        intent: &TradeIntent,
        context: &MarketContext,
    ) -> Result<(String, Option<OrderUpdate>)> {
        intent.validate()?;
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("Predict client sequence overflow")?;
        let id = format!("predict-{}-{}", self.chain_id(), self.sequence);
        telemetry::diagnostic("predict_submit", &id, "enter");
        let capability = pm_contracts::order_capability(
            pm_contracts::auxiliary::Venue::Predict,
            intent.order_kind,
            intent.time_in_force,
            intent.post_only,
        );
        let reason = if capability == pm_contracts::OrderCapability::NotImplemented {
            Some("not_implemented")
        } else if capability != pm_contracts::OrderCapability::Implemented {
            Some("unsupported_combination")
        } else if self.closing {
            Some("session_closing")
        } else if let Some(reason) = self.submit_block_reason(
            managed_quote(intent) && intent.side == OrderSide::Buy,
            &intent.market_id,
        ) {
            Some(reason)
        } else if self.preparing.contains(&intent.market_id) {
            Some("market_refresh_pending")
        } else if self.instruments.get(&intent.market_id).is_some_and(|m| {
            m.yes_id != context.yes_instrument_id
                || m.no_id != context.no_instrument_id
                || m.expiry_ns != context.expiry_ns
        }) {
            Some("instrument_changed")
        } else if self.requests.len() >= MAX_REQUESTS {
            Some("request_queue_full")
        } else if !self.ready(pm_market_data::time::now_ns()) {
            Some("account_not_ready")
        } else {
            None
        };
        if let Some(reason) = reason {
            return Ok((id.clone(), Some(self.deny(&id, intent, reason)?)));
        }
        let chain_id = self.chain_id();
        let slippage_bps = self.config.slippage_bps;
        let instrument = self.instruments.get(&intent.market_id).cloned();
        let cached = self.markets.get(&intent.market_id).cloned();
        // 同轮冷启动只拉一次元数据，各档仍单独验证合约、有效期和金额。
        let market_read = if self.rest.pools.is_some()
            && cached.is_none()
            && let Some(queue) = &mut self.ladder
        {
            queue
                .market_reads
                .retain(|_, read| read.strong_count() != 0);
            let read = queue
                .market_reads
                .entry(intent.market_id.clone())
                .or_default();
            Some(read.upgrade().unwrap_or_else(|| {
                let cell = Arc::new(tokio::sync::OnceCell::new());
                *read = Arc::downgrade(&cell);
                cell
            }))
        } else {
            None
        };
        let permissions = self.wallet.permission_snapshot(&self.assembly.state)?;
        let (rest, rpc, account) = (
            self.rest.clone(),
            self.rpc.clone(),
            self.wallet.trading_account(),
        );
        let (intent, context, response_id) = (intent.clone(), context.clone(), id.clone());
        let sequence = self.sequence;
        let input_received = super::super::rest::input_received();
        telemetry::diagnostic("predict_submit", &id, "validated");
        if managed_quote(&intent) {
            self.preparing_quotes.insert(
                id.clone(),
                PreparingQuote {
                    market_id: intent.market_id.clone(),
                    side: intent.side,
                    outcome: intent.outcome,
                    quantity: intent.quantity,
                    post_only: intent.post_only,
                    reserved_price: intent.limit_price.filter(|_| {
                        matches!(
                            intent.reason.as_str(),
                            pm_strategies::TAIL_V2 | pm_strategies::SYMMETRIC_MAKER_V2
                        )
                    }),
                },
            );
        }
        let eager = maker_quote(&intent) && cached.is_some() && !permissions.is_empty();
        self.schedule_submit(eager, async move {
            telemetry::diagnostic("predict_submit", &response_id, "prepare_start");
            let result = async {
                let market_id = intent.market_id.parse::<u64>()?;
                let metadata = match cached.filter(|m| {
                    m.matches_instruments(
                        &context.yes_instrument_id,
                        &context.no_instrument_id,
                        context.expiry_ns,
                    ) && m
                        .validate(&intent.market_id, chain_id, pm_market_data::time::now_ns())
                        .is_ok()
                }) {
                    Some(m) => m,
                    None => {
                        telemetry::diagnostic("predict_submit", &response_id, "market_start");
                        let data = match &market_read {
                            Some(read) => read.get_or_try_init(|| rest.market(market_id)).await?,
                            None => &rest.market(market_id).await?,
                        };
                        telemetry::diagnostic("predict_submit", &response_id, "market_received");
                        ExecutionMarket::from_response(
                            data,
                            market_id,
                            chain_id,
                            [
                                context.yes_instrument_id.clone(),
                                context.no_instrument_id.clone(),
                            ],
                            pm_market_data::time::now_ns(),
                            context.expiry_ns,
                        )?
                    }
                };
                telemetry::diagnostic("predict_submit", &response_id, "metadata_ready");
                let book: Option<MarketBook> =
                    if intent.order_kind == OrderKind::Market && intent.limit_price.is_none() {
                        telemetry::diagnostic("predict_submit", &response_id, "book_start");
                        Some(rest.book(market_id, chain_id, intent.outcome).await?)
                    } else {
                        None
                    };
                telemetry::diagnostic("predict_submit", &response_id, "book_ready");
                let order = metadata
                    .build_order(
                        &intent,
                        account,
                        U256::from(sequence),
                        U256::ZERO,
                        pm_market_data::time::now_ns(),
                        book.as_ref(),
                        slippage_bps,
                    )
                    .context(INVALID_ORDER)?;
                let (neg, yield_bearing) = metadata.flags();
                let steps = chain::approvals(chain_id, neg, yield_bearing, intent.side)?;
                let mut capacities = Vec::new();
                telemetry::diagnostic("predict_submit", &response_id, "approvals_start");
                for step in &steps {
                    if !permissions
                        .iter()
                        .any(|(s, cap)| s == step && *cap >= order.order.makerAmount)
                    {
                        capacities
                            .push((step.clone(), rpc.approval_capacity(step, account).await?));
                    }
                }
                telemetry::diagnostic("predict_submit", &response_id, "approvals_received");
                Ok(Prepared {
                    instrument,
                    metadata,
                    order,
                    steps,
                    capacities,
                    book,
                    input_received,
                })
            }
            .await;
            telemetry::diagnostic("predict_submit", &response_id, "preparation_done");
            Response::Prepared {
                id: response_id,
                intent,
                context,
                result,
            }
        });
        telemetry::diagnostic("predict_submit", &id, "return");
        Ok((id, None))
    }

    // 热路径只推进到首次等待。就绪报价仍须经过本轮撤回、期限、限额和资金复核。
    fn schedule_submit(
        &mut self,
        eager: bool,
        task: impl Future<Output = Response> + Send + 'static,
    ) {
        let Some(queue) = self.ladder.as_mut().filter(|_| eager) else {
            self.requests.spawn(task);
            return;
        };
        let mut task = Box::pin(task);
        match futures_util::FutureExt::now_or_never(task.as_mut()) {
            Some(Response::Prepared {
                id,
                intent,
                context,
                result: Ok(prepared),
            }) => {
                queue.ready.insert(
                    id,
                    ReadyQuote {
                        intent,
                        context,
                        prepared,
                    },
                );
            }
            Some(response) => {
                self.requests.spawn(std::future::ready(response));
            }
            None => {
                self.requests.spawn(task);
            }
        }
    }

    pub(crate) fn enable_ladder(&mut self) {
        self.ladder = Some(Default::default());
    }

    // 只撤回未入账的 ticket。已派发的 MARKET IOC 仍需等待真实终态。
    pub(crate) fn expire_preparing(&mut self, market: &str) {
        self.preparing_quotes.retain(|_, q| q.market_id != market);
    }

    // 已派发的单不在准备表中，等待接单回执时也不会被盘口变动撤掉。
    pub(crate) fn recheck_tail_quotes(
        &mut self,
        strategy: &pm_strategies::TailV2Strategy,
        context: &pm_contracts::DecisionContext,
    ) {
        let moved = strategy.moved_maker(&context.market);
        self.preparing_quotes.retain(|id, q| {
            if q.market_id != context.market.market_id {
                return true;
            }
            strategy.entry_confirmed
                && if q.post_only {
                    moved != Some(id.as_str())
                } else {
                    q.reserved_price
                        .is_some_and(|price| strategy.can_dispatch_ioc(context, price))
                }
        });
    }

    pub(crate) fn has_prepared_quotes(&self) -> bool {
        self.ladder.as_ref().is_some_and(|q| !q.ready.is_empty())
    }

    // 本轮 WS、POST、控制指令及行情都已处理。已被 sync_quotes 撤回的准备单绝不签发。
    pub(crate) fn dispatch_ladder(
        &mut self,
        gate: impl Fn(&str) -> Option<(i64, usize)>,
    ) -> Result<()> {
        let Some(queue) = self.ladder.as_mut() else {
            return Ok(());
        };
        if queue.ready.is_empty() {
            return Ok(());
        }
        let parallel = self.rest.pools.is_some();
        // 保留原有 IOC/尾盘分组。Maker 准备完成即可单笔派发。
        let mut groups = BTreeMap::<(String, bool), Vec<_>>::new();
        let mut updates = Vec::new();
        for (id, quote) in std::mem::take(&mut queue.ready) {
            if !self.preparing_quotes.contains_key(&id) {
                updates.push(self.deny(&id, &quote.intent, "quote_retired_before_dispatch")?);
                continue;
            }
            groups
                .entry((quote.intent.market_id.clone(), quote.intent.post_only))
                .or_default()
                .push((id, quote));
        }
        let mut budget = self
            .rest
            .limits
            .submit_capacity(if parallel { MAX_REQUESTS } else { 15 });
        for ((market, post_only), mut quotes) in groups {
            let limits = gate(&market);
            if !parallel
                && limits.is_some()
                && self.preparing_quotes.iter().any(|(id, q)| {
                    q.market_id == market
                        && q.post_only == post_only
                        && !quotes.iter().any(|(k, _)| k == id)
                })
            {
                self.ladder.as_mut().unwrap().ready.extend(quotes);
                continue;
            }
            quotes.sort_by_key(|(_, q)| q.prepared.order.order.salt);
            let (deadline, cap) = limits.unwrap_or_default();
            let mut counts = self.inflight_counts(&market);
            // 本轮待派发订单已在准备表中计数。按报价顺序重新分配名额。
            for (_, q) in &quotes {
                if q.intent.side == OrderSide::Buy {
                    counts[usize::from(q.intent.outcome == Outcome::No)] -= 1;
                }
            }
            let mut batch = Vec::new();
            let mut received = None;
            for (id, q) in quotes {
                let side = usize::from(q.intent.outcome == Outcome::No);
                let blocked = if self.closing || pm_market_data::time::now_ns() >= deadline {
                    Some("quote_retired_before_dispatch")
                } else if counts[side] >= cap {
                    Some("maker_inflight_limit")
                } else if batch.len() >= budget {
                    Some("predict_rate_limit")
                } else if parallel {
                    self.submit_block_reason(true, &market)
                } else if self.requests.len() >= MAX_REQUESTS {
                    Some("request_queue_full")
                } else {
                    None
                };
                if let Some(reason) = blocked {
                    self.preparing_quotes.remove(&id);
                    updates.push(self.deny(&id, &q.intent, reason)?);
                    continue;
                }
                let slot = if let Some(pools) = &self.rest.pools {
                    let Some(slot) = (self.requests.len() < MAX_REQUESTS)
                        .then(|| pools.try_write(Route::Submit))
                        .flatten()
                    else {
                        // 只保留可被 sync_quotes 撤回的准备单，绝不排队发送旧签名。
                        self.ladder.as_mut().unwrap().ready.insert(id, q);
                        continue;
                    };
                    Some(slot)
                } else {
                    None
                };
                self.preparing_quotes.remove(&id);
                let stamp = q.prepared.input_received;
                let prior = batch.len();
                if let Some(u) =
                    self.dispatch_prepared(&id, &q.intent, &q.context, q.prepared, &mut batch)?
                {
                    updates.push(u);
                }
                if batch.len() > prior {
                    counts[side] += 1;
                    if parallel {
                        budget -= 1;
                        self.send_orders(std::mem::take(&mut batch), stamp, Some(deadline), slot);
                    } else {
                        received = received.or(stamp);
                    }
                }
            }
            budget -= batch.len();
            self.send_orders(batch, received, Some(deadline), None);
        }
        self.ladder.as_mut().unwrap().updates.extend(updates);
        Ok(())
    }

    fn send_orders(
        &mut self,
        batch: Vec<(OrderIdentity, SignedOrder)>,
        received: Option<u64>,
        deadline: Option<i64>,
        slot: Option<Lease>,
    ) {
        if batch.is_empty() {
            return;
        }
        // 逐笔整数预留可能冻结账户，整批未发送的订单也必须沿正常拒单路径释放。
        let ready = self.ready(pm_market_data::time::now_ns());
        self.pending_submit_batches += 1;
        let rest = self.rest.clone();
        let eager = batch.len() == 1
            && self
                .assembly
                .state
                .records()
                .get(&batch[0].0.client_order_id)
                .and_then(|r| r.details.as_ref())
                .is_some_and(|d| maker_quote(&d.intent));
        self.schedule_submit(eager, async move {
            let results = super::super::rest::with_input(received, async {
                if !ready || deadline.is_some_and(|t| pm_market_data::time::now_ns() >= t) {
                    let reason = if ready {
                        "quote_retired_before_dispatch"
                    } else {
                        "account_not_ready"
                    };
                    vec![
                        Submission::Rejected {
                            reason: reason.into()
                        };
                        batch.len()
                    ]
                } else if let [(id, signed)] = batch.as_slice() {
                    vec![
                        rest.submit_on(id, signed, slot)
                            .await
                            .unwrap_or(Submission::Unknown),
                    ]
                } else {
                    rest.submit_batch(&batch).await
                }
            })
            .await;
            Response::Submitted(batch.into_iter().map(|(id, _)| id).zip(results).collect())
        });
    }

    fn dispatch_prepared(
        &mut self,
        id: &str,
        intent: &TradeIntent,
        context: &MarketContext,
        mut p: Prepared,
        batch: &mut Vec<(OrderIdentity, SignedOrder)>,
    ) -> Result<Option<OrderUpdate>> {
        let now = pm_market_data::time::now_ns();
        telemetry::diagnostic("predict_submit", id, "owner_start");
        if let Some(reason) = self.submit_block_reason(
            managed_quote(intent) && intent.side == OrderSide::Buy,
            &intent.market_id,
        ) {
            return Ok(Some(self.deny(id, intent, reason)?));
        }
        let current = match (self.instruments.get(&intent.market_id), &p.instrument) {
            (Some(latest), Some(prepared)) => Arc::ptr_eq(latest, prepared),
            (None, None) => true,
            _ => false,
        };
        if !current {
            return Ok(Some(self.deny(id, intent, "instrument_changed")?));
        }
        match p.metadata.build_order(
            intent,
            self.wallet.trading_account(),
            p.order.order.salt,
            U256::ZERO,
            now,
            p.book.as_ref(),
            self.config.slippage_bps,
        ) {
            Ok(order) => p.order = order,
            Err(_) => {
                return Ok(Some(self.deny(id, intent, INVALID_ORDER)?));
            }
        }
        telemetry::diagnostic("predict_submit", id, "order_built");
        let checked = (|| -> Result<()> {
            ensure!(!self.closing, "session_closing");
            ensure!(self.ready(now), "account_not_ready");
            ensure!(
                !self
                    .assembly
                    .state
                    .market_needs_verification(&intent.market_id),
                "market_requires_verification"
            );
            if intent.side == OrderSide::Buy {
                ensure!(
                    super::super::account::units(p.order.order.makerAmount)?
                        <= self.account.free_collateral,
                    "insufficient_free_collateral"
                );
            } else {
                let snapshot = self.account.snapshot(
                    context,
                    [
                        p.metadata.token(Outcome::Yes),
                        p.metadata.token(Outcome::No),
                    ],
                    &self.assembly.state,
                    now,
                )?;
                let (qty, pending) = if intent.outcome == Outcome::Yes {
                    (snapshot.yes_position_qty, snapshot.pending_reduce_yes_qty)
                } else {
                    (snapshot.no_position_qty, snapshot.pending_reduce_no_qty)
                };
                ensure!(
                    intent.quantity <= qty - pending + 1e-8,
                    "sell_exceeds_available_position"
                );
            }
            ensure!(
                intent.position_effect != PositionEffect::ReduceOnly
                    || intent.side == OrderSide::Sell,
                "unsupported_reduce_only_buy"
            );
            self.wallet
                .apply_capacities(&p.capacities, &self.assembly.state)?;
            Ok(())
        })();
        if let Err(error) = checked {
            let reason = match error.to_string().as_str() {
                "account_not_ready" => "account_not_ready",
                "market_requires_verification" => "market_requires_verification",
                "insufficient_free_collateral" => "insufficient_free_collateral",
                "sell_exceeds_available_position" => "sell_exceeds_available_position",
                _ => "local_validation_failed",
            };
            return Ok(Some(self.deny(id, intent, reason)?));
        }
        telemetry::diagnostic("predict_submit", id, "snapshot_checked");
        if self
            .wallet
            .check_cached(&p.steps, p.order.order.makerAmount, &self.assembly.state)
            .is_err()
        {
            use super::super::execution_state::TransactionStatus;
            if self.config.allow_approval_transactions
                && self.wallet.can_auto_approve()
                && !self.assembly.state.transactions().values().any(|r| {
                    matches!(
                        r.status,
                        TransactionStatus::Unknown | TransactionStatus::Submitted
                    )
                })
            {
                let permissions = self.wallet.permission_snapshot(&self.assembly.state)?;
                let step = p
                    .steps
                    .iter()
                    .find(|step| {
                        !permissions
                            .iter()
                            .any(|(s, cap)| s == *step && *cap >= p.order.order.makerAmount)
                    })
                    .context("Predict missing permission step")?
                    .clone();
                let (id, intent, rpc, account, required) = (
                    id.to_owned(),
                    intent.clone(),
                    self.rpc.clone(),
                    self.wallet.trading_account(),
                    p.order.order.makerAmount,
                );
                self.requests.spawn(async move {
                    let result = rpc.approval_parameters(&step, required, account).await;
                    Response::ApprovalReady {
                        id,
                        intent,
                        step,
                        required,
                        result,
                    }
                });
                return Ok(None);
            }
            return Ok(Some(self.deny(
                id,
                intent,
                "permission_missing_or_pending",
            )?));
        }
        telemetry::diagnostic("predict_submit", id, "approvals_checked");
        if self.config.dry_run {
            return Ok(None);
        }
        let signing = Instant::now();
        let signed = self.wallet.sign_order(&p.order)?;
        let identity = OrderIdentity {
            client_order_id: id.into(),
            order_hash: signed.hash.to_string(),
        };
        crate::telemetry::ready(id);
        crate::telemetry::link(
            id,
            &identity.order_hash,
            Some(signing.elapsed().as_nanos() as u64),
        );
        // reserve 完成日志追加和内存预留后才创建网络任务，是否同步由执行配置决定。
        if let Err(error) = self.rest.reserve_submission(
            &mut self.assembly.state,
            &identity,
            &signed,
            &p.steps,
            intent,
            now,
        ) {
            self.account.freeze();
            return Err(error);
        }
        self.account.recompute_available(&self.assembly.state)?;
        telemetry::diagnostic("predict_submit", id, "account_recomputed");
        self.install_market(intent.market_id.clone(), p.metadata)?;
        self.sync_order(id)?;
        self.revision = self.revision.wrapping_add(1);
        let dispatched_ns = pm_market_data::time::now_ns();
        batch.push((identity, signed));
        Ok(Some(OrderUpdate {
            market_id: intent.market_id.clone(),
            instrument_id: intent.instrument_id.clone(),
            client_order_id: id.into(),
            status: OrderEventStatus::Submitted,
            ts_event_ns: dispatched_ns,
            ts_init_ns: dispatched_ns,
            filled_quantity: 0.,
            fill_correction: None,
            average_fill_price: None,
            reason: "local_dispatched".into(),
        }))
    }

    fn install_market(&mut self, id: String, market: ExecutionMarket) -> Result<()> {
        let (neg, yield_bearing) = market.flags();
        let contract = chain::conditional_tokens(self.chain_id(), neg, yield_bearing)?;
        for outcome in [Outcome::Yes, Outcome::No] {
            self.account
                .token_contracts
                .insert(market.token(outcome).to_string(), contract);
        }
        self.markets.insert(id, market);
        Ok(())
    }

    pub fn market_ready(&self, id: &str) -> bool {
        self.markets.contains_key(id) && !self.preparing.contains(id)
    }

    pub fn start_prepare_market(&mut self, m: &PredictMarket) -> Result<()> {
        let now = pm_market_data::time::now_ns();
        // 同版本尚未返回，或缓存仍可用时，不重复发送 GET。
        if self
            .instruments
            .get(&m.market_id)
            .is_some_and(|v| **v == *m)
            && (self.preparing.contains(&m.market_id)
                || self.markets.get(&m.market_id).is_some_and(|cached| {
                    cached.validate(&m.market_id, self.chain_id(), now).is_ok()
                }))
        {
            return Ok(());
        }
        if !self.rest.limits.allows(Route::Other) {
            self.markets.remove(&m.market_id);
            return Ok(());
        }
        ensure!(
            self.requests.len() < MAX_REQUESTS,
            "Predict request queue full"
        );
        let (rest, m, chain_id) = (self.rest.clone(), Arc::new(m.clone()), self.chain_id());
        let warm = (self.manual_cancels && !self.config.dry_run)
            .then(|| self.wallet.permission_snapshot(&self.assembly.state))
            .transpose()?;
        let (rpc, owner) = (self.rpc.clone(), self.wallet.trading_account());
        self.preparing.insert(m.market_id.clone());
        self.instruments.insert(m.market_id.clone(), m.clone());
        self.requests.spawn(async move {
            let result = async {
                Ok(ExecutionMarket::from_response(
                    &rest.market(m.market_id.parse()?).await?,
                    m.market_id.parse()?,
                    chain_id,
                    [m.yes_id.clone(), m.no_id.clone()],
                    pm_market_data::time::now_ns(),
                    m.expiry_ns,
                )?)
            }
            .await;
            // 两边首单共用同一买入授权。只预读未缓存的额度，失败仍由发单路径校验。
            let mut capacities = Vec::new();
            if let (Ok(market), Some(cached)) = (&result, warm) {
                let (neg, yield_bearing) = market.flags();
                if let Ok(steps) = chain::approvals(chain_id, neg, yield_bearing, OrderSide::Buy) {
                    for step in steps {
                        if !cached.iter().any(|(s, _)| *s == step)
                            && let Ok(capacity) = rpc.approval_capacity(&step, owner).await
                        {
                            capacities.push((step, capacity));
                        }
                    }
                }
            }
            Response::Market {
                instrument: m,
                result,
                capacities,
            }
        });
        Ok(())
    }

    pub fn drain_commands(&mut self) -> Vec<ExecutionCommandUpdate> {
        self.command_updates.drain(..).collect()
    }

    fn publish_command(&mut self, command: ExecutionCommandUpdate) -> Result<()> {
        command.validate()?;
        ensure!(
            self.closing || self.command_updates.len() < COMMAND_CAPACITY,
            "Predict command observation queue full"
        );
        if let Some(ledger) = self.ledgers.get_mut(&command.market_id) {
            ledger.apply_command(&command)?;
        }
        self.command_updates.push_back(command);
        Ok(())
    }

    fn refresh_deadline(&mut self, id: &str) {
        let Some(r) = self.assembly.state.records().get(id) else {
            return;
        };
        let Some(d) = &r.details else { return };
        let e = &d.execution_evidence;
        if e.cancel_attempts > 0 && !terminal(r.status) {
            self.cancel_backoff.entry(id.into()).or_insert_with(|| {
                CancelGate::RetryAt(retry_at(
                    Instant::now(),
                    self.cancel_policy.cancel_retry_interval_ms,
                    e.cancel_attempts,
                ))
            });
        }
        if let (Some(received), Some(delay)) = (e.lock_received_ns, e.lock_delay_ns) {
            if self
                .lock_deadlines
                .get(id)
                .is_none_or(|(old, _)| *old != received)
            {
                if let Some(at) = Instant::now().checked_add(Duration::from_nanos(delay)) {
                    self.lock_deadlines.insert(id.into(), (received, at));
                }
            }
        }
    }

    // POST 已提供可撤的订单号，但还没有 WS 入簿事件。两种状态在账本中保持独立。
    pub(crate) fn observe_quote_id(
        &self,
        strategy: &mut pm_strategies::SelectedStrategy,
        update: &OrderUpdate,
    ) -> bool {
        let pm_strategies::SelectedStrategy::MakerV2(maker) = strategy else {
            return false;
        };
        self.assembly
            .state
            .records()
            .get(&update.client_order_id)
            .and_then(|r| r.details.as_ref())
            .is_some_and(|d| {
                d.order_id.is_some()
                    && maker.observe_order_id(
                        &update.market_id,
                        &update.client_order_id,
                        d.pending_cancel,
                    )
            })
    }

    pub(crate) fn sync_quotes(
        &mut self,
        strategy: &mut pm_strategies::SelectedStrategy,
        retire: bool,
    ) -> Result<()> {
        if retire {
            strategy.retire_quotes();
        }
        let ladder = matches!(strategy, pm_strategies::SelectedStrategy::MakerV2(_));
        let mut ids = Vec::new();
        for order in strategy.retiring_orders() {
            // 准备中的报价还没有进入执行账本，禁止异步返回后再发单。
            let id = &order.client_order_id;
            self.preparing_quotes.remove(id);
            // 多档换价在拿到订单号前可恢复原价。停机和数据失效仍须立即登记撤单。
            if order.acknowledged
                || self.assembly.state.records().get(id).is_some_and(|r| {
                    retire || !ladder || r.details.as_ref().is_some_and(|d| d.order_id.is_some())
                })
            {
                ids.push(id.clone());
            }
        }
        self.start_cancels(&ids)
    }

    /// 显式撤单、策略、恢复与关闭都只添加意图，发送共享计划中已到期的请求。
    pub fn start_cancel(&mut self, id: &str) -> Result<()> {
        self.start_cancels(&[id.to_owned()])
    }

    pub(super) fn start_cancels(&mut self, ids: &[String]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let mut eligible = Vec::new();
        // 一轮使用同一截止时刻，避免扫描过程中跨过重试时间，把同批订单拆散。
        let (now_ns, now) = (pm_market_data::time::now_ns(), Instant::now());
        for id in ids {
            if !eligible.contains(&id) && self.plan_removal(id, now_ns, now)? {
                eligible.push(id);
            }
        }
        for batch in eligible.chunks(MAX_REMOVALS) {
            // 停机期间主循环已停止消费观测，清理结束后统一排出，不能因此卡住撤单。
            let slots = if self.closing {
                batch.len()
            } else {
                COMMAND_CAPACITY
                    .saturating_sub(self.command_updates.len() + self.pending_cancel_results)
                    / 2
            };
            // Maker 的撤单任务由独立池限并发，发单和普通查询不能耗尽其任务名额。
            let slot = self
                .rest
                .pools
                .as_ref()
                .and_then(|p| p.try_write(Route::Cancel));
            let available = if self.rest.pools.is_some() {
                slot.is_some()
            } else {
                self.requests.len() < MAX_REQUESTS
            };
            let n = if slots > 0 && available && self.rest.limits.take(Route::Cancel).is_ok() {
                slots.min(batch.len())
            } else {
                0
            };
            for id in &batch[n..] {
                self.mark_cancel_pending(id)?;
            }
            if n == 0 {
                continue;
            }
            let mut commands = Vec::with_capacity(n);
            let mut venue_ids = Vec::with_capacity(n);
            let dispatched_ns = pm_market_data::time::now_ns();
            for id in &batch[..n] {
                let command = self
                    .account
                    .begin_cancel(&mut self.assembly.state, id, dispatched_ns)?
                    .context("Predict cancel command missing for active order")?;
                self.publish_command(command.clone())?;
                self.cancel_backoff
                    .insert((*id).clone(), CancelGate::InFlight(now, None));
                venue_ids.push(
                    command
                        .venue_order_id
                        .clone()
                        .context("Predict cancel venue id missing")?,
                );
                commands.push(command);
            }
            self.pending_cancel_results += n;
            self.revision = self.revision.wrapping_add(1);
            let rest = self.rest.clone();
            self.requests.spawn(async move {
                let result = rest.remove_on(venue_ids, slot).await;
                Response::Cancelled {
                    commands,
                    result,
                    received: Instant::now(),
                }
            });
        }
        Ok(())
    }

    fn plan_removal(&mut self, id: &str, now_ns: i64, now: Instant) -> Result<bool> {
        if self.config.dry_run {
            return Ok(false);
        }
        let record = self
            .assembly
            .state
            .records()
            .get(id)
            .context("Predict cancel order missing")?;
        if terminal(record.status) {
            return Ok(false);
        }
        let details = record
            .details
            .as_ref()
            .context("Predict cancel details missing")?;
        // 停机补查期间 POST / WS 先返回订单号时，不等慢查询，也不绕过已发撤单的确认。
        if self.closing
            && details.order_id.is_some()
            && details.execution_evidence.cancel_attempts == 0
        {
            self.cancel_backoff.remove(id);
        }
        if matches!(
            self.cancel_backoff.get(id),
            Some(
                CancelGate::InFlight(..)
                    | CancelGate::Verifying { .. }
                    | CancelGate::Checking
                    | CancelGate::Reconcile(_)
            )
        ) {
            return Ok(false);
        }
        if details.order_id.is_none() {
            // POST 和 WS 都可能先给出订单号。等待期间只记一次撤单意图。
            if self.closing && record.order_hash.is_some() {
                self.cancel_backoff
                    .insert(id.into(), CancelGate::Verifying { at: Instant::now() });
            }
            self.mark_cancel_pending(id)?;
            return Ok(false);
        }
        if !self
            .ledgers
            .get(&details.intent.market_id)
            .is_some_and(|l| l.orders().contains_key(id))
        {
            Self::project_order(
                &mut self.ledgers,
                &self.cancel_policy,
                self.manual_cancels,
                record,
            )?;
        }
        let ledger = self
            .ledgers
            .get_mut(&details.intent.market_id)
            .context("Predict cancel ledger missing")?;
        // 先在内存中排期。能发送时由 begin_cancel 在同一条恢复记录中保存意图和派发证据。
        ledger.plan_cancel(id, now_ns)?;
        let due = ledger.cancel_due(id, now_ns);
        self.refresh_deadline(id);
        if self.lock_deadlines.get(id).is_some_and(|(_, at)| *at > now)
            || self
                .cancel_backoff
                .get(id)
                .is_some_and(|gate| !matches!(gate, CancelGate::RetryAt(at) if *at <= now))
            || !due
        {
            self.mark_cancel_pending(id)?;
            return Ok(false);
        }
        Ok(true)
    }

    pub(super) fn can_verify_cancel(&self, d: &OrderDetails) -> bool {
        let session = self.assembly.state.session_id;
        d.pending_cancel
            && d.intent.order_kind == OrderKind::Limit
            && d.submitted_session == session
            && d.order_id.is_some()
            // 已校验的 Post-only 回执足以关联撤单，不代表订单已入簿。
            && (d.execution_evidence.accepted_source.is_some()
                || (d.intent.post_only
                    && d.order_status == OrderEventStatus::Submitted
                    && d.execution_evidence.lock_received_ns.is_some()))
            && !d.needs_verification(session)
            && d.settlements
                .values()
                .all(|e| e.phase == super::super::settlement::Phase::Confirmed)
            && (d.filled_wei == "0" || !d.settlements.is_empty())
            && self.ready(pm_market_data::time::now_ns())
            && !self.account.stream_fill_recovery_required
    }

    /// 普通 orderCancelled 也可能是 INVALIDATED。Post-only 的 removed 已独立确认，
    /// 其余订单仍须结合本次撤单结果核验。
    pub(super) fn confirm_cancel(
        &mut self,
        record: &PredictRecoveryRecord,
        event: &WalletEvent,
    ) -> Result<bool> {
        let id = &record.client_order_id;
        let d = record
            .details
            .as_ref()
            .context("Predict cancel details missing")?;
        let info = &event.data["details"];
        let qty = if d.intent.side == OrderSide::Buy {
            &d.taker_amount
        } else {
            &d.maker_amount
        };
        let (quantity, filled) = event.cancel_quantities();
        let market = info["marketId"].as_u64().map(|n| n.to_string());
        let side = if d.intent.side == OrderSide::Buy {
            "BID"
        } else {
            "ASK"
        };
        let clean = self.can_verify_cancel(d)
            && (quantity.is_none() || quantity == Some(integer(qty)?))
            && (filled.is_none() || filled == Some(integer(&d.filled_wei)?))
            && market.as_ref().is_none_or(|m| m == &d.intent.market_id)
            && info["quoteType"].as_str().is_none_or(|s| s == side);
        if let Some(CancelGate::InFlight(_, early)) = self.cancel_backoff.get_mut(id) {
            // 乱序回报里只要有一条与本地冲突，就优先复核它。
            if early.is_none() || !clean {
                *early = Some(Box::new(event.clone()));
            }
            return Ok(false);
        }
        if clean
            && matches!(
                self.cancel_backoff.get(id),
                Some(CancelGate::Verifying { .. } | CancelGate::Checking)
            )
        {
            if quantity.is_some()
                && filled.is_some()
                && market.is_some()
                && info["quoteType"] == side
                && event.data["reason"].is_null()
                && event.data["timestamp"]
                    .as_i64()
                    .is_some_and(|ms| ms > 0 && ms >= d.created_at_ns / 1_000_000)
                && d.execution_evidence
                    .last_command
                    .as_ref()
                    .is_some_and(|c| c.reason == "removed_pending_terminal")
            {
                return Ok(true);
            }
            if let Some(CancelGate::Verifying { at, .. }) = self.cancel_backoff.get_mut(id) {
                *at = Instant::now();
            }
        } else {
            self.escalate_cancel(id);
        }
        Ok(false)
    }

    pub(super) fn escalate_cancel(&mut self, id: &str) {
        if let Some(gate @ (CancelGate::Verifying { .. } | CancelGate::Checking)) =
            self.cancel_backoff.get_mut(id)
        {
            *gate = CancelGate::Reconcile(Instant::now());
        }
        self.last_refresh = Instant::now() - Duration::from_secs(61);
    }

    // WS 未到或字段不全时，只补查原订单。整轮账户核对仍由 poll 的周期和异常门禁控制。
    pub(super) fn check_due_cancels(&mut self) {
        if self.cancel_backoff.is_empty() {
            return;
        }
        let now = Instant::now();
        let state = &self.assembly.state;
        let session = state.session_id;
        for (id, gate) in &mut self.cancel_backoff {
            if self.requests.len() >= MAX_REQUESTS {
                break;
            }
            let CancelGate::Verifying { at } = *gate else {
                continue;
            };
            if at > now {
                continue;
            }
            let Some(record) = state.records().get(id).filter(|r| !terminal(r.status)) else {
                continue;
            };
            if !self.rest.limits.allows(Route::TradingRead) {
                break;
            }
            let Some(hash) = record.order_hash.clone() else {
                continue;
            };
            let updated_at = record.updated_at_ns;
            let rest = self.rest.clone();
            let id = id.clone();
            *gate = CancelGate::Checking;
            self.requests.spawn(async move {
                Response::CancelChecked {
                    id,
                    session,
                    updated_at,
                    result: rest.order(&hash).await,
                }
            });
        }
    }

    fn finish_cancel_check(
        &mut self,
        id: &str,
        session: i64,
        updated_at: i64,
        result: Result<Lookup>,
    ) -> Result<Option<OrderUpdate>> {
        let Some(CancelGate::Checking) = self.cancel_backoff.get(id) else {
            return Ok(None);
        };
        let state = &self.assembly.state;
        let Some(record) = state.records().get(id).filter(|r| !terminal(r.status)) else {
            self.cancel_backoff.remove(id);
            return Ok(None);
        };
        let d = record
            .details
            .as_ref()
            .context("Predict cancel details missing")?;
        let missing_id = self.closing && d.pending_cancel && d.order_id.is_none();
        let current = session == state.session_id
            && updated_at == record.updated_at_ns
            && (missing_id || self.can_verify_cancel(d));
        if current && result.as_ref().is_err_and(|e| e.is::<RateLimited>()) {
            // 共享限频窗口恢复后仍只查原单，期间允许迟到的 WS 直接确认。
            self.cancel_backoff
                .insert(id.into(), CancelGate::Verifying { at: Instant::now() });
            return Ok(None);
        }
        if current
            && let Ok(Lookup::Found(remote)) = &result
            && ((missing_id && remote.status == "OPEN")
                || (matches!(remote.status.as_str(), "CANCELLED" | "EXPIRED")
                    && (missing_id || d.order_id.as_ref() == Some(&remote.id))
                    && !d.needs_verification(session)
                    && integer(&remote.amount_filled)? == integer(&d.filled_wei)?))
            && let Some((next, update)) = apply_remote(
                record,
                remote,
                self.wallet.trading_account(),
                pm_market_data::time::now_ns(),
            )?
        {
            // OPEN 只给撤余量提供身份。远端新增成交须按逐笔证据对账。
            if missing_id && integer(&remote.amount_filled)? != integer(&d.filled_wei)? {
                let mut identified = record.clone();
                identified.details.as_mut().unwrap().order_id = Some(remote.id.clone());
                identified.updated_at_ns = pm_market_data::time::now_ns();
                self.commit_order_control(&identified)?;
                self.account.freeze();
                self.last_refresh = Instant::now() - Duration::from_secs(61);
                return Ok(None);
            }
            self.commit_order_control(&next)?;
            return Ok(Some(update));
        }
        // 查无记录、成交推进、会话切换或结果矛盾都不能释放原单。
        self.escalate_cancel(id);
        Ok(None)
    }

    pub(super) fn poll_requests(&mut self) -> Result<Vec<OrderUpdate>> {
        let mut updates = Vec::new();
        let mut newly_identified = Vec::new();
        // 一个轮次最多消费有界任务快照，给行情和控制请求保留调度机会。
        for _ in 0..MAX_REQUESTS {
            let Some(response) = self
                .ready_request
                .take()
                .or_else(|| self.requests.try_join_next())
            else {
                break;
            };
            match response.context("Predict request task failed; journal retained")? {
                Response::Warmed => {}
                Response::AuthMessage(result) => {
                    match result.and_then(|message| self.wallet.auth_proof(&message)) {
                        Ok(payload) => {
                            let mut rest = self.rest.clone();
                            self.requests.spawn(async move {
                                let result = rest.authenticate_proof(payload).await.map(|()| rest);
                                Response::Authenticated(result)
                            });
                        }
                        Err(error) => {
                            self.reauth_attempted = false;
                            self.defer_read_error(error)?;
                        }
                    }
                }
                Response::Authenticated(result) => match result {
                    Ok(rest) => {
                        self.rest = rest;
                        self.revision = self.revision.wrapping_add(1);
                        self.restart_account_stream();
                        self.last_refresh = Instant::now() - Duration::from_secs(61);
                        self.reauth_attempted = false;
                    }
                    Err(error) => {
                        self.reauth_attempted = false;
                        self.defer_read_error(error)?;
                    }
                },
                Response::Prepared {
                    id,
                    intent,
                    context,
                    result,
                } => {
                    if self.preparing_quotes.contains_key(&id)
                        && let Some(queue) = &mut self.ladder
                        && let Ok(prepared) = result
                    {
                        queue.ready.insert(
                            id,
                            ReadyQuote {
                                intent,
                                context,
                                prepared,
                            },
                        );
                        continue;
                    }
                    if managed_quote(&intent) && self.preparing_quotes.remove(&id).is_none() {
                        updates.push(self.deny(&id, &intent, "quote_retired_before_dispatch")?);
                        continue;
                    }
                    match result {
                        Ok(prepared) => {
                            let stamp = prepared.input_received;
                            let mut batch = Vec::new();
                            if let Some(u) = self
                                .dispatch_prepared(&id, &intent, &context, prepared, &mut batch)?
                            {
                                updates.push(u);
                            }
                            self.send_orders(batch, stamp, None, None);
                        }
                        Err(error) => {
                            let reason = if error.downcast_ref::<&str>() == Some(&INVALID_ORDER) {
                                INVALID_ORDER
                            } else {
                                "preparation_failed"
                            };
                            updates.push(self.deny(&id, &intent, reason)?);
                        }
                    }
                }
                Response::Submitted(results) => {
                    self.pending_submit_batches -= 1;
                    for (identity, result) in results {
                        let id = &identity.client_order_id;
                        let awaiting_submission = self
                            .assembly
                            .state
                            .records()
                            .get(id)
                            .and_then(|r| r.details.as_ref())
                            .is_some_and(|d| d.order_status == OrderEventStatus::Submitted);
                        self.rest.apply_submission(
                            &mut self.assembly.state,
                            &identity,
                            &result,
                            pm_market_data::time::now_ns(),
                        )?;
                        self.revision = self.revision.wrapping_add(1);
                        self.account.recompute_available(&self.assembly.state)?;
                        self.refresh_deadline(id);
                        self.sync_order(id)?;
                        let record = &self.assembly.state.records()[id];
                        let details = record
                            .details
                            .as_ref()
                            .context("Predict submission details missing")?;
                        if matches!(result, Submission::Unknown)
                            && self.ladder.is_some()
                            && details.intent.post_only
                            && awaiting_submission
                            && details.order_id.is_none()
                        {
                            self.mark_cancel_pending(id)?;
                            self.last_refresh = Instant::now() - Duration::from_secs(61);
                            continue;
                        }
                        if details.verification_required.is_some() {
                            self.last_refresh = Instant::now() - Duration::from_secs(61);
                        } else if awaiting_submission
                            && managed_quote(&details.intent)
                            && details.intent.side == OrderSide::Buy
                            && details.rejection_reason.as_deref() == Some(INSUFFICIENT_COLLATERAL)
                        {
                            // 余额是账户级约束，换价和换方向都不能绕过。撤单不受影响。
                            self.maker_balance_rejected_at = Some(Instant::now());
                        }
                        // 迟到的 POST 仍须校验身份并合并撤单锁，避免重发 WS 已报告的状态。
                        if awaiting_submission {
                            let mut update = super::super::settlement::order_update(
                                record,
                                pm_market_data::time::now_ns(),
                            )?;
                            update.reason = details.rejection_reason.clone().unwrap_or_default();
                            updates.push(update);
                        }
                        if details.intent.post_only
                            && details.pending_cancel
                            && details.order_id.is_some()
                        {
                            newly_identified.push(id.clone());
                        }
                    }
                }
                Response::Cancelled {
                    commands,
                    result,
                    received,
                } => {
                    self.pending_cancel_results -= commands.len();
                    for (index, command) in commands.into_iter().enumerate() {
                        let result = result.as_ref().map(|rows| rows[index]);
                        if let Err(error) = &result {
                            if error
                                .downcast_ref::<super::super::rest::SessionExpired>()
                                .is_some()
                            {
                                self.last_refresh = Instant::now() - Duration::from_secs(61);
                            }
                        }
                        let (update, canceled) = self.account.finish_cancel(
                            &mut self.assembly.state,
                            command,
                            result,
                            pm_market_data::time::now_ns(),
                        )?;
                        let id = update.client_order_id.clone();
                        let attempt = update.attempt.unwrap_or_default();
                        self.publish_command(update)?;
                        if self.assembly.state.records()[&id]
                            .details
                            .as_ref()
                            .is_none_or(|d| d.execution_evidence.cancel_attempts != attempt)
                        {
                            continue;
                        }
                        self.revision = self.revision.wrapping_add(1);
                        if let Some(canceled) = canceled {
                            // 早到的 WS 撤单终态已在 InFlight 中，不能重新占用笔数。
                            if !matches!(
                                self.cancel_backoff.get(&id),
                                Some(CancelGate::InFlight(_, Some(_)))
                            ) && let Some(d) = &self.assembly.state.records()[&id].details
                                // Maker V2 的 removed 同时释放笔数，晚到成交仍由执行账本接收。
                                && d.intent.reason != pm_strategies::SYMMETRIC_MAKER_V2
                            {
                                self.removed_quotes.insert(
                                    id.clone(),
                                    (
                                        d.intent.market_id.clone(),
                                        d.intent.outcome,
                                        received + Duration::from_secs(1),
                                    ),
                                );
                            }
                            self.sync_order(&id)?;
                            updates.push(canceled);
                            continue;
                        }
                        use super::super::rest::Removal;
                        let at = if result.as_ref().is_err_and(|e| e.is::<RateLimited>()) {
                            // 限频到期由共享窗口控制，避免再叠加指数退避。
                            Instant::now()
                        } else {
                            // 同一轮失败只影响各自的撤单，不能叠加到全局对账退避。
                            if (result.is_err() || matches!(result, Ok(Removal::Unknown)))
                                && !terminal(self.assembly.state.records()[&id].status)
                            {
                                self.failed_cancels.insert(id.clone());
                            }
                            let retry = retry_at(
                                received,
                                self.cancel_policy.cancel_retry_interval_ms,
                                attempt,
                            );
                            result
                                .as_ref()
                                .err()
                                .and_then(|e| e.downcast_ref::<super::super::recovery::Retryable>())
                                .and_then(|e| e.retry_after)
                                .and_then(|d| received.checked_add(d))
                                .map_or(retry, |at| at.max(retry))
                        };
                        let gate = if matches!(result, Ok(Removal::Removed | Removal::Noop)) {
                            // 重发会推进 revision，导致较慢的账户核对永远过期。
                            // 等待 WS 佐证，超时再按订单哈希补查。
                            CancelGate::Verifying { at }
                        } else {
                            CancelGate::RetryAt(at)
                        };
                        let previous = self.cancel_backoff.insert(id.clone(), gate);
                        let record = self.assembly.state.records().get(&id);
                        if record.is_none_or(|r| terminal(r.status)) {
                            self.cancel_backoff.remove(&id);
                        } else if let Some(CancelGate::InFlight(_, Some(event))) = previous {
                            updates.extend(self.apply_execution_event(&event)?);
                        } else if matches!(
                            self.cancel_backoff.get(&id),
                            Some(CancelGate::Verifying { .. })
                        ) && !record
                            .and_then(|r| r.details.as_ref())
                            .is_some_and(|d| self.can_verify_cancel(d))
                        {
                            self.escalate_cancel(&id);
                        }
                    }
                }
                Response::CancelChecked {
                    id,
                    session,
                    updated_at,
                    result,
                } => {
                    updates.extend(self.finish_cancel_check(&id, session, updated_at, result)?);
                }
                Response::Market {
                    instrument,
                    result,
                    capacities,
                } => {
                    let id = &instrument.market_id;
                    if self
                        .instruments
                        .get(id)
                        .is_some_and(|latest| Arc::ptr_eq(latest, &instrument))
                    {
                        self.preparing.remove(id);
                        if result
                            .as_ref()
                            .is_err_and(|error| error.is::<RateLimited>())
                        {
                            self.markets.remove(id);
                            continue;
                        }
                        let market = result.context("Predict market preparation failed")?;
                        self.wallet
                            .apply_capacities(&capacities, &self.assembly.state)?;
                        self.install_market(id.clone(), market)?;
                    }
                }
                Response::ApprovalReady {
                    id,
                    intent,
                    step,
                    required,
                    result,
                } => {
                    use super::super::execution_state::{ChainRecord, TransactionStatus};
                    match result {
                        Ok(parameters)
                            if !self.closing
                                && !self.assembly.state.transactions().values().any(|r| {
                                    matches!(
                                        r.status,
                                        TransactionStatus::Unknown | TransactionStatus::Submitted
                                    )
                                }) =>
                        {
                            let signed = self.wallet.sign_approval(&step, required, parameters)?;
                            let record = ChainRecord {
                                hash: signed.hash.to_string(),
                                chain_id: self.chain_id(),
                                nonce: parameters.0,
                                status: TransactionStatus::Unknown,
                            };
                            self.assembly.state.append_transaction(record.clone())?;
                            let rpc = self.rpc.clone();
                            self.requests.spawn(async move {
                                let result =
                                    rpc.send_approval(signed.hash, signed.rpc_params()).await;
                                Response::ApprovalSent {
                                    id,
                                    intent,
                                    record,
                                    result,
                                }
                            });
                        }
                        _ => updates.push(self.deny(
                            &id,
                            &intent,
                            "approval_preparation_failed_or_pending",
                        )?),
                    }
                }
                Response::ApprovalSent {
                    id,
                    intent,
                    mut record,
                    result,
                } => {
                    if let Ok(status) = result {
                        record.status = status;
                    }
                    self.assembly.state.append_transaction(record)?;
                    updates.push(self.deny(&id, &intent, "approval_pending")?);
                }
            }
        }
        self.start_cancels(&newly_identified)?;
        Ok(updates)
    }
}
