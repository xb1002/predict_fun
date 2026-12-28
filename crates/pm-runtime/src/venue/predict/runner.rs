use super::{
    PredictPriceToBeatSource, instruments::instrument_map, observation,
    session::INSUFFICIENT_COLLATERAL,
};
use crate::{
    config::RuntimeConfig,
    models::{SnapshotPrice, Tick, price_on_tick},
    price_to_beat::{PriceToBeatManager, PriceToBeatSource, PriceToBeatState},
    recording::Recorder,
};
use anyhow::{Context, Result, ensure};
use pm_contracts::{
    CanonicalEvent, DecisionContext, ManagedStrategy, OrderEventStatus, OrderUpdate,
    PriceToBeatKey, TradeIntent,
};
use pm_models::data::Bar;
use pm_nautilus::{
    pricing_input::PricingPriceStream,
    snapshot::{SnapshotAssembler, SnapshotConfig},
};
use pm_strategies::{QUOTE_TTL_NS, SelectedStrategy};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

enum Input {
    Events(Vec<(CanonicalEvent, u64)>),
    Book(pm_contracts::BookFreshness),
}

// REST 补柱期间继续接收 WS。丢弃已被历史覆盖的柱，遇到第二个缺口继续暂停报价。
fn next_live_bar(queue: &mut VecDeque<Bar>, latest: Option<i64>) -> Option<Bar> {
    if let Some(last) = latest {
        while queue.front().is_some_and(|bar| bar.timestamp_ns <= last) {
            queue.pop_front();
        }
        if queue.front()?.timestamp_ns > last + pm_models::NS_PER_SECOND {
            return None;
        }
    }
    queue.pop_front()
}

type BarHistory = (Vec<Bar>, Vec<pm_market_data::NormalizedEvent>);

pub(super) async fn backfill_bars(
    config: RuntimeConfig,
    required: usize,
    latest: Option<i64>,
    factors: bool,
) -> Result<BarHistory> {
    let bars =
        crate::warmup::fetch_history(&config, required, latest, pm_market_data::time::now_ns())
            .await?;
    ensure!(!bars.is_empty(), "Predict 历史补齐未取得缺失的秒线");
    let events = if factors {
        crate::warmup::fetch_factor_history(&config, pm_market_data::time::now_ns()).await?
    } else {
        Vec::new()
    };
    Ok((bars, events))
}

// 方向可能在首笔成交前就锁定，不能只从活跃订单恢复。
#[derive(Default)]
struct TailSides(BTreeMap<String, (i64, pm_contracts::Outcome)>);

impl TailSides {
    fn load(path: Option<&std::path::Path>) -> Result<Self> {
        if let Some(path) = path
            && path.try_exists()?
        {
            return Ok(Self(serde_json::from_slice(&std::fs::read(path)?)?));
        }
        Ok(Self::default())
    }

    fn remember(
        &mut self,
        path: Option<&std::path::Path>,
        market: &pm_contracts::MarketSnapshot,
        side: pm_contracts::Outcome,
    ) -> Result<()> {
        if let Some(&(expiry, previous)) = self.0.get(&market.market_id) {
            ensure!(expiry == market.expiry_ns, "Tail V2 market expiry mismatch");
            if previous == side {
                return Ok(());
            }
        }
        self.0.retain(|_, (end, _)| *end > market.timestamp_ns);
        self.0
            .insert(market.market_id.clone(), (market.expiry_ns, side));
        if let Some(path) = path {
            pm_archive::files::atomic_write(path, &serde_json::to_vec(&self.0)?, true)?;
        }
        Ok(())
    }
}

struct Market {
    snapshots: SnapshotAssembler,
    adjustments: Option<crate::adjustments::MarketAdjustments>,
    strategy: pm_strategies::SelectedStrategy,
    maker: MakerEvents,
    decisions: u64,
    candidates: u64,
    initial_recorded: bool,
}

impl Market {
    fn advance(&mut self, now: i64, limits: &SnapshotConfig) -> Result<()> {
        if let SelectedStrategy::TailV2(s) = &mut self.strategy {
            s.set_input_limits(limits.max_book_age_ns, limits.max_bbo_age_ns);
            let config = &mut self.snapshots.config;
            (config.max_book_age_ns, config.max_bbo_age_ns) =
                s.snapshot_limits_ns(&self.snapshots.instruments.context.market_id);
        }
        self.snapshots.advance(now)
    }

    fn quote_deadline(&self) -> Option<i64> {
        let q = self.maker.ladder_quote.as_ref()?;
        Some(match &self.strategy {
            SelectedStrategy::TailV2(s) if s.entry_confirmed => {
                q.entry_until.unwrap_or(q.rest_until)
            }
            _ => q.rest_until,
        })
    }

    fn dispatch_limits(&self) -> Option<(i64, usize)> {
        let cap = match &self.strategy {
            SelectedStrategy::MakerV2(maker) => maker.max_inflight_per_side(),
            SelectedStrategy::TailV2(s) if s.entry_confirmed => usize::MAX,
            _ => return None,
        };
        Some((self.maker.ladder_quote.as_ref()?.entry_until?, cap))
    }

    // 只推进模型，不经过 ladder_price、策略决策或执行。定时复核只读修正状态。
    fn price_without_book(
        &mut self,
        pricing: &mut pm_models::PricingEngine,
        models: Option<&crate::factor_models::PricingModels>,
        tick: Tick,
        recorder: Option<&Recorder>,
        run: &str,
    ) -> Result<()> {
        let Some((snapshot, reason)) = self
            .snapshots
            .snapshot_for_pricing_only(tick.now, tick.market_trigger)
        else {
            return Ok(());
        };
        if let SnapshotPrice::Ready(fair) = price_on_tick(
            pricing,
            models,
            &self.snapshots,
            &snapshot,
            self.adjustments.as_mut(),
            tick,
        )? && let Some(r) = recorder
        {
            r.record_pricing_only(run, &snapshot, &fair, reason)?;
        }
        Ok(())
    }

    fn recheck_published_model(
        &mut self,
        snapshot: &mut pm_contracts::MarketSnapshot,
        previous_until: i64,
        pricing: &mut pm_models::PricingEngine,
        models: &crate::factor_models::PricingModels,
    ) -> Result<Option<pm_contracts::PricingResult>> {
        let SelectedStrategy::TailV2(s) = &self.strategy else {
            return Ok(None);
        };
        let now = pm_market_data::time::now_ns();
        if now >= previous_until
            || !s.has_resting_maker(&snapshot.market_id)
            || !models.published_after_tick(snapshot.timestamp_ns, now)
        {
            return Ok(None);
        }
        // 新模型只在实际可见时刻复核一次，不回填到行情时间，也不续期。
        let Some(current) = self.snapshots.snapshot_for_decision(now, true)? else {
            return Ok(None);
        };
        let SnapshotPrice::Ready(fair) = price_on_tick(
            pricing,
            Some(models),
            &self.snapshots,
            &current,
            self.adjustments.as_mut(),
            Tick {
                now,
                refresh: false,
                market_trigger: false,
            },
        )?
        else {
            return Ok(None);
        };
        let until = s.quote_deadlines_ns(&current, snapshot.timestamp_ns).1;
        let quote = LadderQuote::resting_only(fair.clone(), previous_until, until);
        if pm_market_data::time::now_ns() >= quote.rest_until {
            return Ok(None);
        }
        self.maker.ladder_quote = Some(quote);
        *snapshot = current;
        Ok(Some(fair))
    }

    fn decide(
        &mut self,
        context: &DecisionContext,
        live: bool,
        enabled: bool,
    ) -> Result<(Vec<TradeIntent>, Option<&'static str>)> {
        if live
            && enabled
            && self
                .maker
                .ladder_quote
                .as_ref()
                .is_some_and(|q| q.entry_until.is_none())
            && let SelectedStrategy::TailV2(s) = &mut self.strategy
        {
            s.recheck_resting(context)?;
            return Ok((vec![], s.last_no_trade_reason));
        }
        observation::decide_for_mode(&mut self.strategy, context, live, enabled)
    }

    fn needs_tail_recheck(&self, id: &str) -> bool {
        self.maker.ladder_quote.is_some()
            && matches!(&self.strategy, SelectedStrategy::TailV2(s) if s.has_resting_maker(id))
    }

    fn recheck_tail(&mut self, context: &DecisionContext) -> Result<()> {
        let SelectedStrategy::TailV2(s) = &mut self.strategy else {
            unreachable!("tail recheck requires tail_v2")
        };
        if self
            .maker
            .ladder_quote
            .as_ref()
            .is_some_and(|q| q.entry_until.is_none())
        {
            s.recheck_resting(context)?;
            return Ok(());
        }
        s.recheck_on_timer(context)?;
        // 定时重算不改变原 tick 的发单时限或行情时间，只能收回授权。
        if !s.entry_confirmed
            && let Some(q) = &mut self.maker.ladder_quote
        {
            q.entry_until = None;
        }
        Ok(())
    }

    fn withdraw_quotes(&mut self, session: &mut super::session::Session) -> Result<()> {
        self.maker.ladder_quote = None;
        if matches!(self.strategy, SelectedStrategy::TailV2(_)) {
            session.expire_preparing(&self.snapshots.instruments.context.market_id);
        }
        session.sync_quotes(&mut self.strategy, true)
    }
}

#[derive(Default)]
struct MakerEvents {
    order_changed: bool,
    resume_pending: bool,
    positions: Option<[f64; 7]>,
    checked_account: Option<pm_contracts::ExecutionSnapshot>,
    ladder_quote: Option<LadderQuote>,
}

struct LadderQuote {
    entry_until: Option<i64>,
    rest_until: i64,
    fair: pm_contracts::PricingResult,
}

impl LadderQuote {
    fn resting_only(fair: pm_contracts::PricingResult, previous_until: i64, until: i64) -> Self {
        Self {
            entry_until: None,
            rest_until: previous_until.min(until),
            fair,
        }
    }
}

impl MakerEvents {
    // 每个有效行情 tick 都重新定价，执行事件只能复用尚未过期的 Fair。
    fn ladder_price(
        &mut self,
        market_tick: Option<&pm_contracts::MarketSnapshot>,
        strategy: &SelectedStrategy,
        now: i64,
        price: impl FnOnce() -> Result<SnapshotPrice>,
    ) -> Result<SnapshotPrice> {
        if let Some(m) = market_tick {
            self.ladder_quote = None;
            let t = m.timestamp_ns;
            let (entry_until, rest_until) = if let SelectedStrategy::TailV2(s) = strategy {
                s.quote_deadlines_ns(m, t)
            } else {
                let until = t.saturating_add(QUOTE_TTL_NS).min(m.expiry_ns);
                (until, until)
            };
            if now < rest_until {
                let result = price()?;
                if let SnapshotPrice::Ready(fair) = &result {
                    self.ladder_quote = Some(LadderQuote {
                        entry_until: Some(entry_until),
                        rest_until,
                        fair: fair.clone(),
                    });
                }
                return Ok(result);
            }
        }
        if let Some(quote) = &self.ladder_quote
            && now < quote.rest_until
        {
            return Ok(SnapshotPrice::Ready(quote.fair.clone()));
        }
        self.ladder_quote = None;
        Ok(SnapshotPrice::Unavailable("maker_quote_stale"))
    }

    // 撤单终态后仍可能收到迟到成交，此时策略已经释放了订单槽位。
    fn observe_account(&mut self, account: &pm_contracts::ExecutionSnapshot) -> bool {
        self.resume_pending |= !account.opening_allowed;
        // 零手续费成交确认时持仓不变，但原先保留的方向额度已经释放。
        let positions = [
            account.yes_position_qty,
            account.no_position_qty,
            account.rollback_yes_qty,
            account.rollback_no_qty,
            account.pending_reduce_yes_qty,
            account.pending_reduce_no_qty,
            account.unpaired_max_cost.unwrap_or_default(),
        ];
        self.positions
            .replace(positions)
            .is_some_and(|old| old != positions)
    }

    fn recheck_account(
        &mut self,
        maker: &mut pm_strategies::SelectedStrategy,
        account: pm_contracts::ExecutionSnapshot,
    ) {
        let position_changed = self.observe_account(&account);
        if let SelectedStrategy::MakerV2(s) = maker
            && (position_changed || !account.opening_allowed)
        {
            s.invalidate_targets(&account.market_id);
        }
        self.order_changed |= position_changed;
        maker.recheck_limits(&account);
        // 撤掉准备中的报价会改变待成交量，只复用本轮没有撤单的快照。
        self.checked_account = maker.retiring_orders().next().is_none().then_some(account);
    }

    fn apply_update(
        &mut self,
        strategy: &mut pm_strategies::SelectedStrategy,
        update: &OrderUpdate,
        intent: Option<&TradeIntent>,
    ) -> Result<()> {
        self.order_changed |= strategy.apply_order_update(update)?;
        if !strategy.manages_orders() {
            return Ok(());
        }
        if !matches!(
            update.status,
            OrderEventStatus::Denied | OrderEventStatus::Rejected | OrderEventStatus::Canceled
        ) {
            return Ok(());
        }
        if update.reason == INSUFFICIENT_COLLATERAL {
            self.resume_pending = true;
            return Ok(());
        }
        let reason = update.reason.split(':').next().unwrap_or_default();
        match reason {
            "predict_rate_limit"
            | "predict_cancel_unresolved"
            | "predict_collateral_pending"
            | "account_not_ready"
            | "market_refresh_pending"
            | "market_requires_verification" => {
                self.resume_pending = true;
            }
            "quote_retired_before_dispatch" => self.order_changed = true,
            "rejectedPostOnly" | "rejectedDuplicate" | "noMarketMatch" | "selfTradePrevention" => {
                if let Some(intent) = intent {
                    strategy.suppress_rejected_quote(intent, true);
                }
            }
            "predict_validation"
            | "local_validation_failed"
            | "preparation_expired_or_invalid"
            | "not_implemented"
            | "unsupported_combination" => {
                if let Some(intent) = intent {
                    strategy.suppress_rejected_quote(intent, false);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn take_resume(&mut self, available: bool) -> bool {
        let resumed = self.resume_pending && available;
        self.resume_pending = !available;
        resumed
    }
}

// 定价日志会合并同一采样窗口内的 tick。随订单保留实际决策输入，避免事后用相邻行情代替。
fn tail_entry_inputs(context: &DecisionContext) -> serde_json::Value {
    let m = &context.market;
    serde_json::json!({
        "market_ns": m.timestamp_ns, "priced_ns": context.pricing.timestamp_ns,
        "spot": m.spot, "strike": m.strike,
        "spot_age_ns": m.spot_age_ns, "book_age_ns": m.book_age_ns,
    })
}

fn recheck_quotes(
    session: &mut super::session::Session,
    markets: &mut BTreeMap<String, Market>,
    enabled: bool,
    report: impl Fn(&str, &mut SelectedStrategy, &str) -> Result<()>,
) -> Result<()> {
    let now = pm_market_data::time::now_ns();
    for (id, child) in markets {
        child.maker.checked_account = None;
        if !child.strategy.manages_orders() {
            continue;
        }
        let retire = !enabled || !session.ready(now) || !session.market_ready(id);
        if retire {
            if matches!(child.strategy, SelectedStrategy::TailV2(_)) {
                session.expire_preparing(id);
            }
            child.maker.resume_pending = true;
        } else {
            let account = session.snapshot(&child.snapshots.instruments.context, now)?;
            if let SelectedStrategy::TailV2(s) = &child.strategy
                && (!s.entry_confirmed || !s.within_cap(&account))
            {
                session.expire_preparing(id);
            }
            child.maker.recheck_account(&mut child.strategy, account);
            if child.maker.checked_account.is_some() {
                continue;
            }
        }
        session.sync_quotes(&mut child.strategy, retire)?;
        report(id, &mut child.strategy, "execution_paused")?;
    }
    Ok(())
}

fn shutdown_signal() -> std::io::Result<impl Future<Output = std::io::Result<()>>> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        Ok(async move {
            tokio::select! {
                _ = terminate.recv() => Ok(()),
                _ = interrupt.recv() => Ok(()),
            }
        })
    }
    #[cfg(not(unix))]
    Ok(tokio::signal::ctrl_c())
}

fn monitor_stale(timeout: Option<Duration>, heartbeat: Option<Instant>) -> bool {
    timeout.is_some_and(|limit| heartbeat.is_none_or(|last| last.elapsed() >= limit))
}

pub async fn run(mut config: RuntimeConfig, seconds: Option<u64>) -> Result<()> {
    ensure!(
        config.venue == crate::config::Venue::Predict,
        "expected Predict venue"
    );
    config.validate_venue(false)?;
    let restored = crate::control::restore(&mut config)?;
    config.validate_venue(false)?;
    ensure!(
        config.log_dir.is_some() && config.strategy_recording.enabled,
        "Predict observation requires enabled recording and logDir"
    );
    let crate::live::RuntimeInputs {
        data,
        mut pricing,
        sources: assembly,
        adjustments,
    } = crate::live::RuntimeInputs::load(&config)?;
    let mut input_health = crate::health::InputHealth::from_config(&data);
    // 恢复旧单前即订阅，启动和预热期间的停止请求也要进入撤单清理。
    let stop_request = shutdown_signal()?;
    tokio::pin!(stop_request);
    let _state_lock = observation::initialize_state(&config)?;
    super::maintenance::begin(&config)?;
    // 先接流，再预热：模型等待期间不能错过开盘样本和价格历史。
    let factor_feed = pm_market_data::factor_feed::FactorFeed::default();
    let factor_service = crate::factors::FactorService::start(&config.factors, &factor_feed)?;
    let mut model_service = crate::factor_models::ModelService::start_for_runtime(
        &config,
        factor_service
            .as_ref()
            .map(|s| s.handle.cache.clone())
            .unwrap_or_default(),
    )?;
    let predictions = model_service.as_ref().and_then(|s| {
        crate::factor_models::PricingModels::new(s.reader.clone(), &config.factor_models)
    });
    let app = pm_market_data::MarketDataApplication::start_with_factors(
        data,
        HashMap::new(),
        config.factors.sources()?,
        factor_feed,
    )
    .await
    .context("启动 Predict 行情及采集恢复失败")?;
    let (tx, mut rx) = mpsc::channel(50_000);
    let overflow = Arc::new(AtomicBool::new(false));
    let (single, batch, book) = (tx.clone(), tx.clone(), tx);
    let (o1, o2, o3) = (overflow.clone(), overflow.clone(), overflow.clone());
    app.feed.subscribe_callbacks(
        move |e| {
            // publish_batch 还会把最后一条发给 single；Predict 深度和派生报价只消费批次。
            if e.envelope().stream == "orderbook" || e.envelope().source == "predict_public_bbo" {
                return;
            }
            if single
                .try_send(Input::Events(vec![(
                    e.clone(),
                    crate::telemetry::Stamp::now().mono_ns,
                )]))
                .is_err()
            {
                o1.store(true, Ordering::Relaxed);
            }
        },
        move |e| {
            if batch
                .try_send(Input::Events(
                    e.iter()
                        .cloned()
                        .map(|event| (event, crate::telemetry::Stamp::now().mono_ns))
                        .collect(),
                ))
                .is_err()
            {
                o2.store(true, Ordering::Relaxed);
            }
        },
        move |f| {
            if book.try_send(Input::Book(f.clone())).is_err() {
                o3.store(true, Ordering::Relaxed);
            }
        },
    );
    let mut execution = match super::session::Session::start(&config).await {
        Ok(session) => session,
        Err(error) => {
            if let Some(service) = &mut model_service {
                service.close();
            }
            if let Some(service) = factor_service {
                service.close().await;
            }
            app.close().await?;
            return Err(error.context("启动 Predict 执行会话失败"));
        }
    };
    let tail = config.strategy_name == pm_strategies::TAIL_V2;
    let maker = config.strategy_name == pm_strategies::SYMMETRIC_MAKER_V2;
    let ladder = tail || maker;
    if ladder && let Some(session) = &mut execution {
        session.enable_ladder();
    }
    let mut completed_run = None;
    let mut dispatch_contexts = BTreeMap::<String, serde_json::Value>::new();
    let result=async {
        let stopped = tokio::select! {
            biased;
            result = &mut stop_request => { result?; true },
            result = async {
                crate::warmup::prepare(&mut pricing, &config, pm_market_data::time::now_ns()).await?;
                if factor_service.is_some() {
                    crate::warmup::prepare_factor_history(&config, &app, pm_market_data::time::now_ns()).await?;
                }
                Ok::<_, anyhow::Error>(())
            } => { result?; false },
        };
        let run_id=format!("predict-{}-{}",config.trader_id,pm_market_data::time::now_ns());
        let mut settings=restored.unwrap_or(pm_control::Settings {schema_version:1,revision:0,trader_id:config.trader_id.clone(),symbol:config.symbol.clone(),strategy_name:config.strategy_name.clone(),strategy:pm_control::canonical(&config.strategy_name,config.strategy.clone())?,gtc:Some(pm_control::GtcSettings{cancel_mode:config.gtc_cancel_mode,cancel_after_ms:config.gtc_cancel_after_ms,cancel_retry_interval_ms:config.gtc_cancel_retry_interval_ms}),order_submission_enabled:config.order_submission_enabled && execution.as_ref().is_some_and(|s|!s.dry_run()),applied_at_ns:pm_market_data::time::now_ns(),request:None,restart_source:None});
        settings.order_submission_enabled &= execution.as_ref().is_some_and(|s| !s.dry_run());
        settings.gtc.get_or_insert(pm_control::GtcSettings{cancel_mode:config.gtc_cancel_mode,cancel_after_ms:config.gtc_cancel_after_ms,cancel_retry_interval_ms:config.gtc_cancel_retry_interval_ms});
        let (control_tx,mut control_rx)=tokio::sync::mpsc::channel(256);
        let (_stop,stop_rx)=tokio::sync::watch::channel(false);
        let control_config=config.control.clone();
        let monitor_timeout = control_config.as_ref().and_then(|c| c.monitor_timeout_seconds)
            .map(|s| Duration::from_secs(s.get()));
        let mut heartbeat = None;
        let controlling=async {if let Some(c)=&control_config {crate::control::serve(c,control_tx,stop_rx).await} else {std::future::pending::<Result<()>>().await}};
        tokio::pin!(controlling);
        let mut recorder=config.log_dir.as_ref().map(|d|Recorder::start_with_config(d.join("runtime.jsonl"),config.strategy_recording.clone())).transpose()?;
        if let Some(r)=&recorder {super::auxiliary::record_run(r,&config,&run_id,&pricing,adjustments.as_ref(),execution.is_some(),&settings)?;}
        let mut transport=recorder.as_ref().map(|r| crate::order_telemetry::TransportRecording::start(r,run_id.clone(),256)).transpose()?;
        let mut public_recording=super::auxiliary::PublicRecording::default();
        let baseline=PredictPriceToBeatSource::default();let mut manager=PriceToBeatManager::default();
        let mut history=PricingPriceStream::new("btc".into(),"BTCUSDT.BINANCE".into(),assembly.snapshot_config().clone())?;
        let side_file = config.state_dir.as_ref().or(config.predict_execution.state_dir.as_ref())
            .filter(|_| tail).map(|p| p.join("tail-v2-sides.json"));
        let mut sides = TailSides::load(side_file.as_deref())?;
        let mut markets=BTreeMap::<String,Market>::new();let mut statuses=HashMap::<String,String>::new();
        let report_withdrawal = |market: &str, strategy: &mut SelectedStrategy, fallback: &str| -> Result<()> {
            let SelectedStrategy::TailV2(s) = strategy else { return Ok(()); };
            while let Some(event) = s.take_withdrawal() {
                let Some(r) = &recorder else { continue; };
                let reason = if event.reason=="withdraw" {fallback} else {event.reason};
                r.record_critical(serde_json::json!({
                    "kind": "tail_maker_withdrawal", "run_id":run_id, "market_id":market,
                    "timestamp_ns":pm_market_data::time::now_ns(),"client_order_id":event.client_order_id,
                    "reason":reason,"fair":event.fair
                }))?;
            }
            Ok(())
        };
        let record_commands = |session: &mut super::session::Session| -> Result<()> {
            for command in session.drain_commands() { if let Some(r)=&recorder { r.record_critical(serde_json::json!({"kind":"execution_command_update","run_id":run_id,"update":command}))?; } }
            Ok(())
        };
        let mut economics=super::economic_recording::EconomicRecording::default();
        if let Some(s)=&mut execution {s.assembly.state.enable_audit();s.account.inventory_events=Some(Vec::new());}
        let started=Instant::now();let mut maintenance=tokio::time::interval(Duration::from_millis(100));
        let mut last_model_tick=Instant::now()-Duration::from_secs(1);let mut decisions=0_u64;let mut candidates=0_u64;
        let mut metrics=pm_nautilus::metrics::Metrics::new(config.observability.enabled);
        let mut health_window_start=pm_market_data::time::now_ns();
        let mut last_health=Instant::now()-Duration::from_secs(config.observability.window_seconds);
        let mut waiting_bars = VecDeque::new();
        let mut backfill = tokio::task::JoinSet::<Result<BarHistory>>::new();
        loop {
            if stopped || seconds.is_some_and(|s|started.elapsed()>=Duration::from_secs(s)){break;}
            let mut control = None;
            let mut maintenance_tick = false;
            let quote_deadline = markets.values().filter_map(Market::quote_deadline).min();
            tokio::select! {
                result=&mut controlling=>{result?;anyhow::bail!("Predict control service stopped");},
                Some(command)=control_rx.recv()=>{control=Some(command);},
                result=&mut stop_request=>{result?;break;},
                _=maintenance.tick()=>{maintenance_tick=true;},
                _=async {
                    if let Some(deadline) = quote_deadline {
                        let remaining = deadline.saturating_sub(pm_market_data::time::now_ns());
                        tokio::time::sleep(Duration::from_nanos(remaining.max(0) as u64)).await;
                    }
                }, if execution.is_some() && quote_deadline.is_some()=>{},
                Some(result)=backfill.join_next(), if !backfill.is_empty()=>{
                    let (bars, events) = result.context("Predict backfill task failed")??;
                    crate::warmup::apply_history(&mut pricing, &config, bars)?;
                    if !events.is_empty() {app.seed_factor_bars(&events)?;}
                }
                _=async { if let Some(session)=&mut execution { session.wait_for_activity().await; } }, if execution.is_some()=>{},
                input=rx.recv()=>{
                    let Some(input)=input else {anyhow::bail!("Predict feed closed")};
                    match input {
                        Input::Events(events)=>{
                            for (event, received_mono_ns) in events {
                                input_health.observe(&event,&mut metrics);
                                match &event {
                                    CanonicalEvent::OraclePrice(o) if o.envelope.source=="predict_public"=>{baseline.observe(o)?;}
                                    CanonicalEvent::Quote(q) if q.envelope.source=="binance"=>{history.receive_quote(q,q.envelope.ts_init_ns)?;}
                                    CanonicalEvent::Bar(b)=>waiting_bars.push_back(Bar::from(b)),
                                    _=>{}
                                }
                                for child in markets.values_mut(){if child.snapshots.instruments.accepts(&event){child.snapshots.ingest_with_received_mono(event.clone(),Some(received_mono_ns))?;}}
                            }
                        }
                            Input::Book(f)=>{for child in markets.values_mut(){
                                if f.instrument_id==child.snapshots.instruments.context.yes_instrument_id {child.snapshots.ingest_book_freshness(f.clone())?;
                            if !f.valid && config.evaluation_recording_enabled {if let Some(r)=&recorder {public_recording.gap(r,&run_id,&child.snapshots.instruments.context.market_id,f.received_ns,"book_transport_or_snapshot_unavailable")?;}}
                        }}}
                    }
                }
            }
            ensure!(!overflow.load(Ordering::Relaxed),"Predict observation input overflow");
            if let Some(error)=app.failed(){anyhow::bail!(error);}
            if !waiting_bars.is_empty() && backfill.is_empty() {
                while let Some(bar) = next_live_bar(&mut waiting_bars, pricing.latest_bar_timestamp_ns()) {
                    pricing.update_bar(bar)?;
                }
            }
            let repairing = !waiting_bars.is_empty();
            let now=pm_market_data::time::now_ns();
            // 心跳只在本次进程内生效。超时先持久化禁单，再走正常停机撤单及账户核对。
            if settings.order_submission_enabled && monitor_stale(monitor_timeout, heartbeat) {
                let pause = pm_control::Update {
                    request_id: format!("monitor-expired-{}", settings.revision),
                    expected_revision: settings.revision,
                    order_submission_enabled: Some(false),
                    strategy_patch: None,
                    gtc_patch: None,
                };
                apply_control(&mut config, &mut settings, &mut markets, &pause, now, &recorder, &run_id,
                    execution.as_ref().is_some_and(|s| !s.dry_run()))?;
                break;
            }
            if last_health.elapsed()>=Duration::from_secs(config.observability.window_seconds) {
                if let Some(r)=&recorder {r.record_metrics(crate::recording::MetricsRecord {
                    schema_version:2,kind:"metrics_window",run_id:run_id.clone(),timestamp_ns:now,
                    window_start_ns:health_window_start,runtime:None,
                    interval:Some(crate::recording::MetricsIntervalRecord {start_ns:health_window_start,end_ns:now,
                        runtime:metrics.window(),inputs:input_health.window(),bridge:pm_nautilus::metrics::Metrics::new(false).window(),markets:vec![]}),
                    bridge_metrics:None,bridge_health:serde_json::Value::Null,
                    input_health:input_health.snapshot(now),transport:app.health(),rv_worker:None,
                    model:pricing.rv_runtime.diagnostic_state(now),recorder:Some(r.health()),markets:vec![],audit_sequence:None,
                },false)?;}
                metrics.reset_window();input_health.reset_window();health_window_start=now;
                last_health=Instant::now();
            }
            let discovered=app.predict_market_updates.borrow().clone();
            if let Some(session)=&mut execution {
                for m in discovered.iter().filter(|m|m.active_at(now) && markets.contains_key(&m.market_id)) {
                    session.start_prepare_market(m)?;
                }
                // 定时唤醒和盘口失同步不一定有报价触发。先撤回失效报价，再处理异步发单结果。
                for (id, child) in &mut markets {
                    if !child.strategy.manages_orders() { continue; }
                    child.advance(now, assembly.snapshot_config())?;
                    let paused = repairing || !settings.order_submission_enabled || !session.ready(now) || !session.market_ready(id);
                    child.maker.resume_pending |= paused;
                    let reason = if now >= child.snapshots.instruments.context.expiry_ns {Some("market_expired")}
                        else if paused {Some("execution_paused")}
                        else if let Some(cause) = child.snapshots.market_data_unavailable_reason(now) {Some(cause)}
                        else if child.maker.ladder_quote.as_ref().is_some_and(|q| now >= q.rest_until) {Some("quote_deadline")}
                        else if !pricing.rv_runtime.can_predict(now) {Some("rv_stale")}
                        else if let Some(cause) = predictions.as_ref().and_then(|p| {
                            let reason = p.unavailable_reason(now)?;
                            // 预检取时后模型刚发布，先禁用旧入场信号，本轮用实际可见的新帧复核。
                            if child.needs_tail_recheck(id) && p.published_after_tick(now, pm_market_data::time::now_ns()) {
                                if let Some(q) = &mut child.maker.ladder_quote {q.entry_until = None;}
                                maintenance_tick = true;
                                metrics.increment("tail_rv_guard_recheck");
                                None
                            } else {Some(reason)}
                        }) {Some(cause)}
                        else if baseline.conflicted(child.snapshots.instruments.context.start_ns) {Some("baseline_conflict")}
                        else if !discovered.iter().any(|m| m.market_id == *id && m.active_at(now)) {Some("market_inactive")}
                        else {None};
                    if let Some(reason) = reason {
                        child.withdraw_quotes(session)?;
                        report_withdrawal(id, &mut child.strategy, reason)?;
                    } else if let SelectedStrategy::TailV2(s) = &mut child.strategy
                        && s.entry_confirmed && child.maker.ladder_quote.as_ref().is_some_and(|q| q.entry_until.is_none_or(|t| now >= t))
                    {
                        // 在新 tick 覆盖缓存前淘汰旧 ticket，保留已经派发的挂单。
                        s.entry_confirmed = false;
                        session.expire_preparing(id);
                    }
                }
                let account_time = session.account.updated_at_ns;
                let was_ready = session.ready(now);
                let updates=session.poll().await?;
                for id in session.take_released_slots() {
                    if let Some(child) = markets.get_mut(&id)
                        && matches!(child.strategy, pm_strategies::SelectedStrategy::MakerV2(_))
                    {
                        child.maker.order_changed=true;
                    }
                }
                // 账户快照已包含这批成交，先同步所有订单再复核，避免重复计算部分成交。
                if !updates.is_empty() || session.account.updated_at_ns != account_time || session.has_prepared_quotes()
                    || (was_ready && !session.ready(pm_market_data::time::now_ns())) {
                    for update in &updates {
                        if let Some(child) = markets.get_mut(&update.market_id) {
                            let intent = session.assembly.state.records().get(&update.client_order_id)
                                .and_then(|r| r.details.as_ref()).map(|d| &d.intent);
                            child.maker.apply_update(&mut child.strategy, update, intent)?;
                            child.maker.order_changed |= session.observe_quote_id(&mut child.strategy, update);
                        }
                    }
                    recheck_quotes(session, &mut markets, settings.order_submission_enabled, report_withdrawal)?;
                }
                record_commands(session)?;
                if let Some(r)=&recorder {economics.record(r,&config,&run_id,&mut session.account,&mut session.assembly.state,now)?;}
                for update in updates {
                    if update.reason == "local_dispatched" || update.status == pm_contracts::OrderEventStatus::Denied {
                        if let Some(mut row)=dispatch_contexts.remove(&update.client_order_id) {
                            row["kind"]=serde_json::json!("order_dispatch");
                            row["timestamp_ns"]=serde_json::json!(update.ts_init_ns);
                            row["dispatched"]=serde_json::json!(update.reason == "local_dispatched");
                            row["stage"]=serde_json::json!(if update.reason == "local_dispatched" { "request_dispatched" } else { "denied_before_dispatch" });
                            row["reason"]=serde_json::json!(update.reason);
                            if let Some(r)=&recorder {r.record_critical(row)?;}
                        }
                    }
                    if let Some(r)=&recorder {r.record_critical(serde_json::json!({"kind":"predict_order_update","execution_semantics_version":2,"accepted_source":session.assembly.state.records().get(&update.client_order_id).and_then(|r|r.details.as_ref()).and_then(|d|d.execution_evidence.accepted_source.as_deref()),"run_id":run_id,"update":update}))?;}}
            }
            // 先撤回失效报价并处理执行回报，再启动唯一的补柱任务。退出作用域自动中止下载。
            if repairing && backfill.is_empty() {
                backfill.spawn(backfill_bars(config.clone(), pricing.required_history_rows(),
                    pricing.latest_bar_timestamp_ns(), factor_service.is_some()));
            }
            while let Some(command)=control.take().or_else(||control_rx.try_recv().ok()){

                match command {
                    crate::control::Command::Status(reply)=>{let _=reply.send(control_snapshot(&settings,&run_id,now,execution.as_ref()));}
                    crate::control::Command::Maintenance {heartbeat: contact, reply}=>{
                        let state=maintenance_snapshot(&settings,&run_id,now,execution.as_ref(),&markets)?;
                        if reply.send(state).is_ok() && contact.is_some() {
                            heartbeat=contact;
                        }
                    }
                    crate::control::Command::Update(update,reply)=>{
                        let result=if update.order_submission_enabled == Some(true) && monitor_stale(monitor_timeout, heartbeat) {
                            Err(anyhow::anyhow!("fresh monitor heartbeat required"))
                        } else {
                            apply_control(&mut config,&mut settings,&mut markets,&update,now,&recorder,&run_id,execution.as_ref().is_some_and(|s| !s.dry_run()))
                        };
                        if result.is_ok() && let Some(session) = &mut execution {
                            recheck_quotes(session, &mut markets, settings.order_submission_enabled, report_withdrawal)?;
                        }
                        let _=reply.send(pm_control::Reply {applied:result.is_ok(),error:result.err().map(|e|e.to_string()),state:control_snapshot(&settings,&run_id,now,execution.as_ref())});
                    }
                }
            }
            statuses.retain(|id,_|discovered.iter().any(|m|m.market_id==*id));
            let retired: Vec<_> = markets.iter().filter(|(id,m)| m.snapshots.instruments.context.expiry_ns<=now || !discovered.iter().any(|v|v.market_id==**id && v.active_at(now)) || baseline.conflicted(m.snapshots.instruments.context.start_ns)).map(|(id,_)|id.clone()).collect();
            for id in retired {
                if let Some(session)=&mut execution {for update in session.cancel_market(&id).await? {
                    if let Some(child)=markets.get_mut(&id){child.strategy.on_order_update(&update)?;}
                    if let Some(r)=&recorder{r.record_critical(serde_json::json!({"kind":"predict_order_update","execution_semantics_version":2,"accepted_source":session.assembly.state.records().get(&update.client_order_id).and_then(|r|r.details.as_ref()).and_then(|d|d.execution_evidence.accepted_source.as_deref()),"run_id":run_id,"update":update}))?;}
                }}
                if let Some(child)=markets.remove(&id) {if let Some(r)=&recorder {
                    let context=&child.snapshots.instruments.context;
                    if execution.as_ref().is_some_and(|s| !s.markets.contains_key(&id)) {
                        r.flush_market(&id);
                        record_status(&recorder,&run_id,&id,"execution_market_unprepared_at_retirement",now,&mut statuses)?;
                    } else {
                        super::auxiliary::record_final(r,&run_id,context,super::auxiliary::snapshot(&config,execution.as_ref(),context,now)?,now,child.decisions,child.candidates)?;
                    }
                }}
                public_recording.retire(&id);
            }
            manager.retire_before(now-300_000_000_000);
            for m in discovered.iter().filter(|m|m.active_at(now)) {
                if baseline.conflicted(m.start_ns){record_status(&recorder,&run_id,&m.market_id,"opening_publish_time_conflicting",now,&mut statuses)?;continue;}
                if let Some(child)=markets.get_mut(&m.market_id) {
                    let context=&child.snapshots.instruments.context;
                    if context.yes_instrument_id!=m.yes_id || context.no_instrument_id!=m.no_id
                        || context.start_ns!=m.start_ns || context.expiry_ns!=m.expiry_ns || context.tick_size!=Some(m.tick_size()) {
                        let mut snapshots=assembly.assembler(instrument_map(m,context.strike,now)?)?;
                        snapshots.inherit_price_stream(&history)?;
                        child.snapshots=snapshots;
                        if adjustments.is_some() {
                            child.adjustments=adjustments.clone();
                            child.maker.ladder_quote=None;
                        }
                        child.maker.checked_account = None;
                    }
                    continue;
                }
                let key=PriceToBeatKey{venue:"predict".into(),market_id:m.market_id.clone(),start_ns:m.start_ns,expiry_ns:m.expiry_ns};
                if manager.begin(&key,now)? {
                    match baseline.candidate(&key).await {
                        Ok(value)=>{manager.confirm(&key,value,now)?;}
                        Err(_)=>{manager.failed(&key,now,&[100,250,1000])?;record_status(&recorder,&run_id,&m.market_id,"opening_publish_time_missing_or_conflicting",now,&mut statuses)?;}
                    }
                }
                if let PriceToBeatState::Confirmed(value)=manager.state(&key) {
                    let mut snapshots=assembly.assembler(instrument_map(m,value.price,now)?)?;snapshots.inherit_price_stream(&history)?;
                    if let Some(r)=&recorder {r.record_critical(serde_json::json!({"schema_version":1,"kind":"evaluation_market","run_id":run_id,"venue":"predict","context":snapshots.instruments.context,"definition":super::auxiliary::market_definition(&config,m)?,"price_to_beat_confirmation":{"value":value,"confirmed_ns":now}}))?;}
                    if let Some(r)=&recorder{r.record_critical(serde_json::json!({"kind":"predict_market","run_id":run_id,"venue":"predict","metadata":m,"price_to_beat":{"price":value.price,"source":value.source,"observed_ns":value.observed_ns,"received_ns":value.received_ns},"price_to_beat_confirmation":{"value":value,"confirmed_ns":now},"pricing_source":"binance_spot_bbo_direct"}))?;}
                    let mut strategy=pm_strategies::create_strategy(&config.strategy_name,Some(config.strategy_config()?))?;
                    if let SelectedStrategy::TailV2(s) = &mut strategy
                        && let Some((expiry, side)) = sides.0.get(&m.market_id)
                    {
                        ensure!(*expiry == m.expiry_ns, "Tail V2 market expiry mismatch");
                        s.lock_side(&m.market_id, *side)?;
                    }
                    if let Some(session)=&mut execution {
                        session.start_prepare_market(m)?;
                        for (intent,update) in session.replay(&m.market_id)? {
                            strategy.replay_order(&intent, &update)?;
                            session.observe_quote_id(&mut strategy, &update);
                        }
                        // 恢复时尚无本轮有效盘口，旧报价不能一直等到首个行情触发。
                        session.sync_quotes(&mut strategy, true)?;
                    }
                    markets.insert(m.market_id.clone(),Market{snapshots,adjustments:adjustments.clone(),strategy,maker:MakerEvents::default(),decisions:0,candidates:0,initial_recorded:false});
                }
            }
            let refresh=last_model_tick.elapsed()>=Duration::from_millis(100);if refresh{last_model_tick=Instant::now();}
            for (id,child) in &mut markets {
                // 所有提前退出分支也要消耗本轮快照，不能跨 poll 使用。
                let checked = child.maker.checked_account.take();
                let mut now=pm_market_data::time::now_ns();
                let market_ready = execution.as_ref().is_none_or(|s| s.market_ready(id));
                let resume_trigger = execution.as_ref().filter(|_| child.strategy.manages_orders()).is_some_and(|s| {
                    let ready = !repairing && market_ready && settings.order_submission_enabled && !s.dry_run() && s.ready(now)
                        && (!child.maker.resume_pending || !s.assembly.state.market_needs_verification(id));
                    child.maker.take_resume(ready && s.submit_block_reason(true, id).is_none())
                });
                if !market_ready {continue;}
                child.advance(now, assembly.snapshot_config())?;child.snapshots.drain_model_events();
                if let Some(r)=&recorder {public_recording.quote(r,&config,&run_id,&child.snapshots,now)?;}
                if repairing {child.maker.ladder_quote = None;continue;}
                let market_trigger = child.snapshots.take_trigger();
                let order_trigger = std::mem::take(&mut child.maker.order_changed);
                // 同轮行情、成交、恢复和风控变化优先。普通确认只核对自己的报价。
                if order_trigger && !market_trigger && !resume_trigger
                    && child.maker.ladder_quote.as_ref().is_some_and(|q| now < q.rest_until)
                    && let (Some(session), SelectedStrategy::MakerV2(strategy)) =
                        (&mut execution, &mut child.strategy)
                    && strategy.reconcile_acknowledgements(id, now)
                {
                    metrics.increment("maker_local_ack");
                    session.sync_quotes(&mut child.strategy, false)?;
                    continue;
                }
                let execution_trigger = order_trigger || resume_trigger;
                let tail_recheck = maintenance_tick && !market_trigger && !execution_trigger
                    && settings.order_submission_enabled && execution.is_some() && child.needs_tail_recheck(id);
                if !market_trigger && !execution_trigger && !tail_recheck {
                    // 单边或空簿本身不一定触发 Maker，沿用 100ms 定时器复核。
                    if maintenance_tick && maker && !baseline.conflicted(child.snapshots.instruments.context.start_ns) {
                        child.price_without_book(&mut pricing, predictions.as_ref(),
                            Tick {now, refresh:true, market_trigger:false}, recorder.as_ref(), &run_id)?;
                    }
                    continue;
                }
                if tail_recheck {metrics.increment("tail_timer_recheck");}
                if order_trigger {metrics.increment("maker_order_trigger");}
                if resume_trigger {metrics.increment("maker_resume_trigger");}
                let (received_ns, received_mono_ns) = if market_trigger {
                    (child.snapshots.last_trigger_received_ns(), child.snapshots.last_trigger_received_mono_ns())
                } else { (None, None) };
                metrics.increment("decision_attempts");
                let decision_started=metrics.start();
                let Some(mut snapshot)=child.snapshots.snapshot_for_decision(now, tail_recheck || (execution_trigger && !(ladder && market_trigger)))? else {
                    if let Some(session) = &mut execution {
                        child.withdraw_quotes(session)?;
                    } else {
                        child.maker.ladder_quote = None;
                    }
                    let reason=child.snapshots.last_unavailable_reason.unwrap_or("snapshot_unavailable");
                    report_withdrawal(id, &mut child.strategy, reason)?;
                    metrics.increment(reason);
                    record_status(&recorder,&run_id,id,reason,now,&mut statuses)?;
                    if market_trigger && maker && !baseline.conflicted(child.snapshots.instruments.context.start_ns) {
                        child.price_without_book(&mut pricing, predictions.as_ref(),
                            Tick {now, refresh, market_trigger:true}, recorder.as_ref(), &run_id)?;
                    }
                    continue;
                };
                let mut price = || price_on_tick(
                    &mut pricing, predictions.as_ref(), &child.snapshots,
                    &snapshot, child.adjustments.as_mut(), Tick {now, refresh, market_trigger},
                );
                let previous_until = child.maker.ladder_quote.as_ref().map(|q| q.rest_until);
                let mut result = if ladder && !tail_recheck {
                    child.maker.ladder_price(market_trigger.then_some(&snapshot), &child.strategy, now, price)?
                } else {
                    price()?
                };
                // 行情和定时复核都可能与模型发布相撞，仅按新帧可见时间重算一次。
                if tail && (market_trigger || tail_recheck) && matches!(result, SnapshotPrice::Unavailable(_))
                    && let (Some(until), Some(models)) = (previous_until, predictions.as_ref())
                    && let Some(fair) = child.recheck_published_model(&mut snapshot, until, &mut pricing, models)?
                {
                    metrics.increment("tail_rv_recheck");
                    if tail_recheck {metrics.increment("tail_timer_rv_recheck");}
                    now = snapshot.timestamp_ns;
                    result = SnapshotPrice::Ready(fair);
                }
                let fair = match result {
                    SnapshotPrice::Ready(fair) => fair,
                    SnapshotPrice::Unavailable(reason) => {
                        if let Some(session) = &mut execution {
                            child.withdraw_quotes(session)?;
                            report_withdrawal(id, &mut child.strategy, reason)?;
                        }
                        metrics.increment(reason);
                        record_status(&recorder, &run_id, id, reason, now, &mut statuses)?;
                        continue;
                    }
                };
                let account_time = if tail || (child.strategy.manages_orders() && execution.is_some()) {now} else {snapshot.timestamp_ns};
                let account = if let Some(mut account) = checked.filter(|_| execution.as_ref().is_some_and(|s| s.ready(now))) {
                    account.timestamp_ns = account_time;
                    account
                } else {
                    let account=super::auxiliary::snapshot(&config,execution.as_ref(),&child.snapshots.instruments.context,account_time)?;
                    if child.strategy.manages_orders() && execution.is_some() {
                        child.maker.observe_account(&account);
                    }
                    account
                };
                if !child.initial_recorded && execution.as_ref().is_none_or(|s|s.ready(now)) {
                    if let Some(r)=&recorder {
                        r.record_critical(serde_json::json!({"schema_version":1,"kind":"trading_initial_position","run_id":run_id,"market_id":id,"timestamp_ns":now,
                            "position":{"timestamp_ns":now,"yes_quantity":account.yes_position_qty,"no_quantity":account.no_position_qty,
                            "yes_cost":(account.yes_position_qty==0.).then_some(0.),"no_cost":(account.no_position_qty==0.).then_some(0.)}}))?;
                    }
                    child.initial_recorded=true;
                }
                let context=DecisionContext{market:snapshot,pricing:fair,execution:account};
                let (mut intents,mut reason)=if tail_recheck {
                    child.recheck_tail(&context)?;
                    (vec![], Some("tail_resting_recheck"))
                } else {
                    child.decide(&context,execution.is_some(),settings.order_submission_enabled)?
                };
                if let SelectedStrategy::TailV2(s) = &child.strategy {
                    if let Some(session) = &mut execution {
                        session.recheck_tail_quotes(s, &context);
                    }
                    if let Some(side) = s.locked_side(id) {
                        sides.remember(side_file.as_deref(), &context.market, side)?;
                    }
                }
                if !intents.is_empty()
                    && let (Some(session), pm_strategies::SelectedStrategy::MakerV2(maker)) = (&execution, &child.strategy)
                {
                    let mut counts=session.inflight_counts(id);
                    intents.retain(|intent| {
                        let count=&mut counts[usize::from(intent.outcome==pm_contracts::Outcome::No)];
                        if *count>=maker.max_inflight_per_side(){return false;}
                        *count+=1;
                        true
                    });
                    if intents.is_empty() {reason=Some("maker_inflight_limit");}
                }
                // 限频或待核实余额时继续管理旧报价，恢复后按最新行情决策。
                if !intents.is_empty()
                    && let Some(block) = execution.as_ref().and_then(|s| s.submit_block_reason(child.strategy.manages_orders(), id))
                {
                    child.maker.resume_pending |= child.strategy.manages_orders();
                    intents.clear();
                    reason = Some(block);
                }
                decisions+=1;candidates+=intents.len() as u64;
                child.decisions+=1;child.candidates+=intents.len() as u64;
                metrics.increment("valid_decisions");
                metrics.add("candidates",intents.len() as u64);
                if let Some(r)=&recorder {
                    super::auxiliary::record_decision(r,&run_id,decisions,now,context.clone(),intents.clone(),reason,settings.order_submission_enabled,settings.revision,child.snapshots.notification_bbo())?;
                }
                metrics.finish("decision_total",decision_started);
                if let Some(age)=received_ns.and_then(|received|pm_nautilus::metrics::timestamp_age(pm_market_data::time::now_ns(),received)){metrics.observe("trigger_to_decision",age);}
                if !intents.is_empty() && (!settings.order_submission_enabled || execution.as_ref().is_none_or(|s|s.dry_run() || !s.ready(now))) {
                    if let Some(r)=&recorder {r.record_critical(serde_json::json!({"schema_version":1,"kind":"signal_gate","run_id":run_id,"market_id":id,"decision_id":format!("{run_id}:{decisions}"),"timestamp_ns":now,"intent_count":intents.len(),"reason":if !settings.order_submission_enabled {"submission_disabled"} else {"execution_not_ready"}}))?;}
                }
                if let Some(session)=&mut execution {
                    if !tail {
                        session.sync_quotes(&mut child.strategy, !settings.order_submission_enabled)?;
                    }
                    if settings.order_submission_enabled && !session.dry_run() {
                        for intent in &intents {
                            match super::rest::with_input(received_mono_ns,async {session.start_submit(intent,&child.snapshots.instruments.context)}).await {
                                Ok((client_id,update))=>{
                                    let mut row=serde_json::json!({"schema_version":1,"kind":"order_ticket","run_id":run_id,"decision_id":format!("{run_id}:{decisions}"),"market_id":id,"timestamp_ns":pm_market_data::time::now_ns(),"trigger_received_ns":received_ns,"input_received_ns":received_ns,"submission_enabled":settings.order_submission_enabled,"parameter_revision":settings.revision,"client_order_id":client_id,"intent":intent,"execution_semantics_version":2,"stage":"local_ticket","queued":update.is_none(),"dispatched":false});
                                    if tail && recorder.is_some() {row["tail_entry_inputs"]=tail_entry_inputs(&context);}
                                    if let Some(denied)=&update {row["kind"]=serde_json::json!("order_dispatch");row["reason"]=serde_json::json!(denied.reason);}
                                    else if recorder.is_some() {dispatch_contexts.insert(client_id.clone(),row.clone());}
                                    if let Some(r)=&recorder {r.record_critical(row)?;}
                                    child.strategy.register_order(&client_id,intent)?;
                                    if let Some(update)=update {
                                        child.maker.apply_update(&mut child.strategy, &update, Some(intent))?;
                                        if let Some(r)=&recorder {r.record_critical(serde_json::json!({"kind":"predict_order_update","execution_semantics_version":2,"accepted_source":session.assembly.state.records().get(&update.client_order_id).and_then(|r|r.details.as_ref()).and_then(|d|d.execution_evidence.accepted_source.as_deref()),"run_id":run_id,"update":update}))?;}}
                                    else {child.strategy.on_order_update(&pm_contracts::OrderUpdate{market_id:intent.market_id.clone(),instrument_id:intent.instrument_id.clone(),client_order_id:client_id,status:pm_contracts::OrderEventStatus::Submitted,ts_event_ns:now,ts_init_ns:now,filled_quantity:0.,fill_correction: None, average_fill_price:None,reason:"predict_unknown_submission".into()})?;}
                                }
                                Err(error)=>{if let Some(r)=&recorder{r.record_critical(serde_json::json!({"schema_version":1,"kind":"signal_gate","run_id":run_id,"decision_id":format!("{run_id}:{decisions}"),"market_id":id,"timestamp_ns":pm_market_data::time::now_ns(),"parameter_revision":settings.revision,"intent_count":1,"reason":"predict_submit_failed","detail":error.to_string()}))?;}}
                            }
                        }
                    }
                    // 仅同步失效委托，未终结的订单继续占用本场额度。
                    if tail {
                        session.sync_quotes(&mut child.strategy, !settings.order_submission_enabled)?;
                        report_withdrawal(id, &mut child.strategy, "execution_paused")?;
                    }
                }
            }
            if let Some(session)=&mut execution {
                // 行情和停止信号可能同时就绪。派发前再检查一次，保留主循环的公平调度。
                if session.has_prepared_quotes()
                    && let Some(result) = futures_util::FutureExt::now_or_never(stop_request.as_mut())
                {
                    result?;
                    break;
                }
                session.dispatch_ladder(|id| {
                    if repairing || !settings.order_submission_enabled {return None;}
                    markets.get(id)?.dispatch_limits()
                })?;
                session.flush_idle_controls()?;
                if maintenance_tick {
                    session.maintain_http();
                }
            }
        }
        if let Some(r)=&recorder {r.record_critical(serde_json::json!({"kind":"run_stopped","run_id":run_id,"timestamp_ns":pm_market_data::time::now_ns(),"cancel_open_orders":true}))?;}
        if let Some(s) = &mut execution {
            let canceled = s.cancel_all().await;
            record_commands(s)?;
            canceled?;
            if let Some(r) = &recorder {
                economics.record(r,&config,&run_id,&mut s.account,&mut s.assembly.state,pm_market_data::time::now_ns())?;
            }
        }
        if let Some(t)=&mut transport {t.close()?;}
        if let Some(r)=&mut recorder {r.close()?;}
        completed_run=Some(run_id.clone());
        println!("{}",serde_json::json!({"venue":"predict","run_id":run_id,"decisions":decisions,"candidates":candidates,"execution_available":execution.is_some(),"health":app.health()}));
        Ok(())
    }.await;
    let cancel = if completed_run.is_none()
        && let Some(session) = &mut execution
    {
        session.cancel_all().await.map(|_| ())
    } else {
        Ok(())
    };
    if let Some(service) = &mut model_service {
        service.close();
    }
    let close = app.close().await;
    if let Some(service) = factor_service {
        service.close().await;
    }
    if let Err(error) = &cancel {
        eprintln!("Predict shutdown cancellation incomplete: {error}; retained recovery state");
    }
    result?;
    cancel?;
    close?;
    if let Some(s) = &mut execution {
        if !s.dry_run() {
            s.assembly.state.save_account_baseline(&s.account)?;
        }
    }
    super::maintenance::stopped(
        &config,
        completed_run
            .as_deref()
            .context("Predict正常停止缺少run_id")?,
        execution.as_ref(),
    )?;
    Ok(())
}

fn maintenance_snapshot(
    settings: &pm_control::Settings,
    run: &str,
    now: i64,
    execution: Option<&super::session::Session>,
    markets: &BTreeMap<String, Market>,
) -> Result<pm_control::MaintenanceSnapshot> {
    let mut risks = Vec::new();
    let mut tokens = std::collections::HashSet::new();
    let mut unknown = execution.is_some_and(|s| !s.ready(now));
    if let Some(session) = execution {
        for (id, market) in markets {
            let context = &market.snapshots.instruments.context;
            // 切场时策略已登记，执行元数据可能仍在请求中。监控不能把缺失的仓位当作零。
            let Some(metadata) = session.markets.get(id) else {
                unknown = true;
                continue;
            };
            let snapshot = session.snapshot(context, now)?;
            tokens.insert(metadata.token(pm_contracts::Outcome::Yes).to_string());
            tokens.insert(metadata.token(pm_contracts::Outcome::No).to_string());
            let nonterminal_orders = session
                .assembly
                .state
                .records()
                .values()
                .filter(|r| {
                    !super::account::terminal(r.status)
                        && r.details
                            .as_ref()
                            .is_some_and(|d| d.intent.market_id == *id)
                })
                .count();
            if nonterminal_orders > 0
                || snapshot.yes_position_qty > 0.
                || snapshot.no_position_qty > 0.
            {
                risks.push(pm_control::MaintenanceRisk {
                    market_id: id.clone(),
                    expiry_ns: context.expiry_ns,
                    nonterminal_orders,
                    has_position: snapshot.yes_position_qty > 0. || snapshot.no_position_qty > 0.,
                });
            }
        }
        unknown |=
            session.account.external_orders > 0
                || session.account.positions.iter().any(|(token, qty)| {
                    *qty > alloy_primitives::U256::ZERO && !tokens.contains(token)
                });
        unknown |= session.assembly.state.records().values().any(|r| {
            !super::account::terminal(r.status)
                && r.details
                    .as_ref()
                    .is_none_or(|d| !markets.contains_key(&d.intent.market_id))
        });
        unknown |= session.assembly.state.records().values().any(|r| {
            !super::account::terminal(r.status)
                || r.details.as_ref().is_some_and(|d| {
                    d.pending_cancel
                        || d.settlements
                            .values()
                            .any(|e| e.phase == super::settlement::Phase::Provisional)
                })
        });
        unknown |= session.assembly.state.transactions().values().any(|t| {
            !matches!(
                t.status,
                super::execution_state::TransactionStatus::Confirmed
                    | super::execution_state::TransactionStatus::Failed
            )
        });
    }
    Ok(pm_control::MaintenanceSnapshot {
        state: control_snapshot(settings, run, now, execution),
        next_boundary_ns: markets
            .values()
            .map(|m| m.snapshots.instruments.context.expiry_ns)
            .min(),
        risks,
        unknown_risk: unknown,
        account_ready: execution.is_some_and(|s| s.ready(now)),
    })
}

fn control_snapshot(
    settings: &pm_control::Settings,
    run: &str,
    now: i64,
    execution: Option<&super::session::Session>,
) -> pm_control::Snapshot {
    pm_control::Snapshot {
        settings: settings.clone(),
        run_id: run.into(),
        timestamp_ns: now,
        execution_available: execution.is_some(),
        execution_ready: execution.is_some_and(|s| !s.dry_run() && s.ready(now)),
        healthy: true,
        reason: if execution.is_none() {
            Some("execution_state_unavailable: Predict observation only".into())
        } else if execution.is_some_and(|s| s.dry_run()) {
            Some("Predict dry run".into())
        } else if !execution.is_some_and(|s| s.ready(now)) {
            Some("Predict account not ready or stale".into())
        } else {
            None
        },
    }
}
fn apply_control(
    config: &mut RuntimeConfig,
    settings: &mut pm_control::Settings,
    markets: &mut BTreeMap<String, Market>,
    update: &pm_control::Update,
    now: i64,
    recorder: &Option<Recorder>,
    run: &str,
    execution_available: bool,
) -> Result<()> {
    config.validate_venue(false)?;
    ensure!(
        update.order_submission_enabled != Some(true)
            || (execution_available
                && config.predict_execution.enabled
                && !config.predict_execution.dry_run),
        "Predict submission requires available live execution"
    );
    ensure!(
        update.gtc_patch.is_none(),
        "Predict GTC timing hot updates are not supported"
    );
    if let Some(previous) = &settings.request {
        if previous.request_id == update.request_id {
            ensure!(previous == update, "request_id already used");
            return Ok(());
        }
    }
    ensure!(
        recorder.as_ref().is_none_or(Recorder::audit_healthy),
        "audit unavailable"
    );
    let next = settings.candidate(update, now, execution_available)?;
    let mut domains = BTreeMap::new();
    // 单独切换下单开关时保留当前市场的拒单记录。
    if next.strategy != settings.strategy || next.strategy_name != settings.strategy_name {
        for (id, market) in markets.iter() {
            let mut strategy = pm_strategies::create_strategy(
                &next.strategy_name,
                Some(pm_control::strategy(
                    &next.strategy_name,
                    next.strategy.clone(),
                )?),
            )?;
            strategy.restore_state(market.strategy.snapshot_state())?;
            domains.insert(id.clone(), strategy);
        }
    }
    let directory = config
        .state_dir
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("control updates require stateDir"))?;
    pm_control::save(&directory.join("control"), &next)?;
    for (id, strategy) in domains {
        let child = markets.get_mut(&id).unwrap();
        child.maker.order_changed |= matches!(
            strategy,
            SelectedStrategy::MakerV2(_) | SelectedStrategy::TailV2(_)
        );
        child.strategy = strategy;
    }
    config.strategy = next.strategy.clone();
    *settings = next;
    config.order_submission_enabled = settings.order_submission_enabled;
    if let Some(r) = recorder {
        r.record_critical(settings.applied_record("control_applied", run, now)?)?;
    }
    Ok(())
}
fn record_status(
    recorder: &Option<Recorder>,
    run: &str,
    market: &str,
    reason: &str,
    now: i64,
    previous: &mut HashMap<String, String>,
) -> Result<()> {
    if previous.get(market).is_none_or(|p| p != reason) {
        if let Some(r) = recorder {
            r.record(serde_json::json!({"kind":"decision_status","run_id":run,"venue":"predict","market_id":market,"timestamp_ns":now,"reason":reason,"observation_assumed":true}))?;
        }
        previous.insert(market.into(), reason.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::common;
    use super::*;
    use pm_contracts::{Outcome, Strategy};

    #[cfg(unix)]
    #[tokio::test]
    async fn sigterm_and_sigint_survive_until_the_next_poll() -> Result<()> {
        use std::process::Command;

        // 隔离真实信号，避免安装的进程级处理器影响并行测试。
        if std::env::var_os("PM_PREDICT_SIGNAL_TEST_CHILD").is_none() {
            let output = Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    std::thread::current().name().unwrap(),
                    "--nocapture",
                ])
                .env("PM_PREDICT_SIGNAL_TEST_CHILD", "1")
                .output()?;
            assert!(output.status.success(), "{output:?}");
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return Ok(());
        }
        for signal in ["-TERM", "-INT"] {
            let stop = shutdown_signal()?;
            let sent = Command::new("kill")
                .args([signal, &std::process::id().to_string()])
                .status()?;
            assert!(sent.success());
            tokio::time::timeout(Duration::from_secs(2), stop).await??;
        }
        Ok(())
    }

    #[test]
    fn tail_remembers_the_latest_direction_and_checks_market_expiry_on_restart() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("tail-v2-sides.json");
        let mut ctx = common::context(0.995, 0.995);
        ctx.market.spot = 100_050.;
        ctx.execution.free_collateral = 0.;
        let mut strategy = pm_strategies::create_strategy(pm_strategies::TAIL_V2, None).unwrap();
        assert!(
            observation::decide(&mut strategy, &ctx)
                .unwrap()
                .0
                .is_empty()
        );
        let SelectedStrategy::TailV2(s) = strategy else {
            unreachable!()
        };
        let side = s.locked_side("market").unwrap();
        let mut sides = TailSides::load(Some(&file)).unwrap();
        sides.remember(Some(&file), &ctx.market, side).unwrap();
        let mut restored = TailSides::load(Some(&file)).unwrap();
        assert_eq!(restored.0["market"], (ctx.market.expiry_ns, Outcome::Yes));
        restored
            .remember(Some(&file), &ctx.market, Outcome::No)
            .unwrap();
        let mut restored = TailSides::load(Some(&file)).unwrap();
        assert_eq!(restored.0["market"], (ctx.market.expiry_ns, Outcome::No));
        ctx.market.expiry_ns += 1;
        assert!(
            restored
                .remember(Some(&file), &ctx.market, Outcome::No)
                .is_err()
        );
        ctx.market.expiry_ns -= 1;
        ctx.market.market_id = "next".into();
        ctx.market.timestamp_ns = ctx.market.expiry_ns;
        ctx.market.expiry_ns += 300_000_000_000;
        restored
            .remember(Some(&file), &ctx.market, Outcome::No)
            .unwrap();
        assert!(!restored.0.contains_key("market"));
    }

    #[test]
    fn tail_reprices_spot_and_ask_ticks_inside_one_quote_lifetime() {
        let mut events = MakerEvents::default();
        let mut strategy = pm_strategies::create_strategy(pm_strategies::TAIL_V2, None).unwrap();
        let start = common::context(0.995, 0.995).market.timestamp_ns;
        for (ms, spot, ask, fair, count) in [
            (0, 100_049., 0.99, 0.995, 0),
            (1, 100_050., 0.99, 0.995, 2),
            (2, 100_050., 0.98, 0.995, 3),
            (3, 100_051., 0.98, 0.994, 0),
        ] {
            let t = start + ms * 1_000_000;
            let mut c = common::context(fair, fair);
            c.market.timestamp_ns = t;
            c.market.spot = spot;
            c.market.min_order_quantity = Some(0.01);
            c.market.yes_bid = 0.97;
            c.market.yes_ask = ask;
            c.market.no_bid = 1. - ask;
            c.market.no_ask = 0.03;
            c.pricing.timestamp_ns = t;
            c.execution.timestamp_ns = t + 10_000;
            let SnapshotPrice::Ready(price) = events
                .ladder_price(Some(&c.market), &strategy, c.execution.timestamp_ns, || {
                    Ok(SnapshotPrice::Ready(c.pricing.clone()))
                })
                .unwrap()
            else {
                panic!("fresh tick")
            };
            c.pricing = price;
            assert_eq!(c.pricing.timestamp_ns, t);
            let quote = events.ladder_quote.as_ref().unwrap();
            assert_eq!(quote.entry_until, Some(t + 500_000_000));
            assert_eq!(quote.rest_until, t + 1_000_000_001);
            let (orders, _) = observation::decide_for_mode(&mut strategy, &c, true, true).unwrap();
            assert_eq!(orders.len(), count);
            if !orders.is_empty() {
                let inputs = tail_entry_inputs(&c);
                assert_eq!(inputs["market_ns"], t);
                assert_eq!(inputs["priced_ns"], t);
                assert_eq!(inputs["spot"], 100_050.);
                assert_eq!(inputs["strike"], 100_000.);
                assert_eq!(inputs["spot_age_ns"], c.market.spot_age_ns);
                assert_eq!(inputs["book_age_ns"], c.market.book_age_ns);
            }
        }
    }

    #[test]
    fn tail_orders_only_reuse_fair_and_spot_ticks_never_refresh_the_book() -> Result<()> {
        let config: RuntimeConfig =
            serde_json::from_str(include_str!("../../../../../configs/predict-tail-v2.json"))?;
        let assembly = crate::pricing_sources::PricingAssembly::for_runtime(&config);
        let venue = serde_json::from_value(serde_json::json!({
            "slug":"sample","market_id":"market","category_id":"456","start_ns":1_000_000_000i64,
            "expiry_ns":300_000_000_000i64,"yes_id":"yes","no_id":"no","price_feed_id":1,
            "symbol":"btcusdt","decimal_precision":2,"trading_enabled":true
        }))?;
        let mut c = common::context(0.995, 0.995);
        let t = c.market.timestamp_ns;
        let mut child = Market {
            adjustments: None,
            snapshots: assembly.assembler(instrument_map(&venue, c.market.strike, t)?)?,
            strategy: pm_strategies::create_strategy(pm_strategies::TAIL_V2, None)?,
            maker: MakerEvents::default(),
            decisions: 0,
            candidates: 0,
            initial_recorded: false,
        };
        c.market.spot = 100_050.;
        c.market.yes_bid = 0.99;
        c.market.yes_ask = 0.;
        c.market.no_bid = 0.;
        c.market.no_ask = 0.01;
        c.market.book_age_ns = 480_000_000;
        child.advance(t, assembly.snapshot_config())?;
        assert_eq!(child.snapshots.config.max_book_age_ns, 500_000_000);
        child
            .maker
            .ladder_price(Some(&c.market), &child.strategy, t, || {
                Ok(SnapshotPrice::Ready(c.pricing.clone()))
            })?;
        let order = child.strategy.decide(&c)?.remove(0);
        child.strategy.register_order("a", &order)?;
        assert_eq!(child.quote_deadline(), Some(t + 20_000_001));
        assert_eq!(child.dispatch_limits(), Some((t + 20_000_001, usize::MAX)));

        assert!(child.needs_tail_recheck("market"));
        assert!(!child.needs_tail_recheck("other"));
        let mut guard = c.clone();
        guard.market.timestamp_ns += 10_000_000;
        guard.market.spot_age_ns += 10_000_000;
        guard.market.book_age_ns += 10_000_000;
        guard.pricing.timestamp_ns += 10_000_000;
        guard.execution.timestamp_ns = guard.market.timestamp_ns;
        guard.execution.pending_yes_qty = order.quantity;
        child.recheck_tail(&guard)?;
        assert_eq!(child.dispatch_limits(), Some((t + 20_000_001, usize::MAX)));
        assert_eq!(
            child.maker.ladder_quote.as_ref().unwrap().fair.timestamp_ns,
            t
        );

        let now = t + 150_000_000;
        child.advance(now, assembly.snapshot_config())?;
        assert_eq!(child.snapshots.config.max_book_age_ns, i64::MAX);
        let SnapshotPrice::Ready(fair) =
            child
                .maker
                .ladder_price(None, &child.strategy, now, || unreachable!())?
        else {
            panic!("resting maker lost its price")
        };
        assert_eq!(fair.timestamp_ns, t);
        c.execution.timestamp_ns = now;
        c.execution.pending_yes_qty = order.quantity;
        assert!(child.strategy.decide(&c)?.is_empty());
        assert_eq!(child.strategy.retiring_orders().count(), 0);
        assert_eq!(child.quote_deadline(), Some(t + 1_000_000_001));
        assert_eq!(child.dispatch_limits(), None);

        // 新预测只保留到原来的截止时间。后续回执也不能把它用作入场信号。
        let mut updated = c.clone();
        updated.market.timestamp_ns = now;
        updated.market.book_age_ns += now - t;
        updated.pricing.timestamp_ns = now;
        child.maker.ladder_quote = Some(LadderQuote::resting_only(
            updated.pricing.clone(),
            child.quote_deadline().unwrap(),
            now + 1_000_000_001,
        ));
        // 定时器与新帧发布相撞时，复核只能维持原单，原先的发单授权也须失效。
        if let SelectedStrategy::TailV2(s) = &mut child.strategy {
            s.entry_confirmed = true;
        }
        let mut eligible = updated.clone();
        eligible.pricing.up_probability = 1.;
        eligible.market.book_age_ns = 10_000_000;
        child.recheck_tail(&eligible)?;
        assert!(matches!(&child.strategy, SelectedStrategy::TailV2(s) if !s.entry_confirmed));
        assert!(child.needs_tail_recheck("market"));
        assert!(child.dispatch_limits().is_none());
        for elapsed in [0, 1_000_000] {
            updated.execution.timestamp_ns = now + elapsed;
            let (orders, reason) = child.decide(&updated, true, true)?;
            assert!(orders.is_empty());
            assert_eq!(reason, Some("tail_resting_recheck"));
            assert_eq!(child.strategy.retiring_orders().count(), 0);
            assert_eq!(child.dispatch_limits(), None);
            assert_eq!(child.quote_deadline(), Some(t + 1_000_000_001));
        }

        let tick = t + 250_000_000;
        c.market.timestamp_ns = tick;
        c.market.book_age_ns += tick - t;
        c.pricing.timestamp_ns = tick;
        c.execution.timestamp_ns = tick;
        child
            .maker
            .ladder_price(Some(&c.market), &child.strategy, tick, || {
                Ok(SnapshotPrice::Ready(c.pricing.clone()))
            })?;
        assert!(child.strategy.decide(&c)?.is_empty());
        assert_eq!(child.strategy.retiring_orders().count(), 0);
        // 行情静默时只复核，概率跌破阈值立即退单，后续定时器不得自行复活。
        c.pricing.up_probability = 0.99;
        child.recheck_tail(&c)?;
        assert_eq!(child.strategy.retiring_orders().count(), 0);
        assert!(child.dispatch_limits().is_none());
        c.pricing.up_probability = 0.98999;
        child.recheck_tail(&c)?;
        assert_eq!(child.strategy.retiring_orders().count(), 1);
        assert!(!child.needs_tail_recheck("market"));
        assert_eq!(child.quote_deadline(), Some(tick + 1_000_000_001));
        let stale = child.maker.ladder_price(
            None,
            &child.strategy,
            tick + 1_000_000_001,
            || unreachable!(),
        )?;
        assert!(matches!(
            stale,
            SnapshotPrice::Unavailable("maker_quote_stale")
        ));
        Ok(())
    }

    #[test]
    fn v2_order_updates_reuse_fair_without_moving_the_deadline() {
        let mut events = MakerEvents::default();
        let strategy =
            pm_strategies::create_strategy(pm_strategies::SYMMETRIC_MAKER_V2, None).unwrap();
        let mut ctx = common::context(0.53, 0.53);
        let t = ctx.market.timestamp_ns;
        let end = ctx.market.expiry_ns;
        let price = || Ok(SnapshotPrice::Ready(ctx.pricing.clone()));
        events
            .ladder_price(Some(&ctx.market), &strategy, t, price)
            .unwrap();
        let reused = events
            .ladder_price(None, &strategy, t + 99_999_999, || unreachable!())
            .unwrap();
        assert!(matches!(reused, SnapshotPrice::Ready(p) if p == ctx.pricing));
        let stale = events
            .ladder_price(None, &strategy, t + 100_000_000, || unreachable!())
            .unwrap();
        assert!(matches!(
            stale,
            SnapshotPrice::Unavailable("maker_quote_stale")
        ));
        assert!(events.ladder_quote.is_none());
        ctx.market.timestamp_ns = end - 1;
        events
            .ladder_price(Some(&ctx.market), &strategy, end - 1, price)
            .unwrap();
        assert_eq!(events.ladder_quote.as_ref().unwrap().rest_until, end);
        let invalid = events
            .ladder_price(Some(&ctx.market), &strategy, end - 1, || {
                Ok(SnapshotPrice::Unavailable("invalid"))
            })
            .unwrap();
        assert!(matches!(invalid, SnapshotPrice::Unavailable("invalid")));
        assert!(events.ladder_quote.is_none());
    }

    #[test]
    fn live_bars_wait_for_history_and_keep_the_next_gap_closed() {
        let bar = |second| Bar {
            timestamp_ns: second * pm_models::NS_PER_SECOND,
            ..Bar::default()
        };
        let mut bars = VecDeque::from([bar(10), bar(13)]);
        assert!(next_live_bar(&mut bars, Some(bar(10).timestamp_ns)).is_none());
        assert_eq!(bars.front(), Some(&bar(13)));
        // 补 11..13 秒时又到达了 14、16 秒，13 秒只应用一次，15 秒仍需要补。
        bars.extend([bar(14), bar(16)]);
        assert_eq!(
            next_live_bar(&mut bars, Some(bar(13).timestamp_ns)),
            Some(bar(14))
        );
        assert!(next_live_bar(&mut bars, Some(bar(14).timestamp_ns)).is_none());
        assert_eq!(bars.front(), Some(&bar(16)));
        assert_eq!(
            next_live_bar(&mut bars, Some(bar(15).timestamp_ns)),
            Some(bar(16))
        );
        assert!(bars.is_empty());
    }

    #[test]
    fn maker_reuses_the_checked_snapshot_only_while_no_quote_needs_retiring() {
        let mut strategy =
            pm_strategies::create_strategy(pm_strategies::SYMMETRIC_MAKER_V1, None).unwrap();
        let ctx = common::context(0.60, 0.60);
        let quote = strategy.decide(&ctx).unwrap().remove(0);
        strategy.register_order("yes", &quote).unwrap();
        let maker = &mut strategy;
        let mut events = MakerEvents::default();
        let mut account = ctx.execution;
        events.recheck_account(maker, account.clone());
        assert_eq!(events.checked_account.as_ref(), Some(&account));
        account.yes_position_qty = 5.;
        events.recheck_account(maker, account);
        assert!(events.checked_account.is_none());
        assert!(events.order_changed);
        assert_eq!(maker.retiring_orders().count(), 1);
    }

    #[test]
    fn pending_reductions_trigger_once_per_account_change() {
        let mut events = MakerEvents::default();
        let mut account = common::context(0.60, 0.60).execution;
        assert!(!events.observe_account(&account));
        for (yes, no) in [(1., 0.), (0., 0.), (0., 1.), (0., 0.)] {
            account.pending_reduce_yes_qty = yes;
            account.pending_reduce_no_qty = no;
            assert!(events.observe_account(&account));
            assert!(!events.observe_account(&account));
        }
    }

    #[test]
    fn late_fills_trigger_once_without_a_working_order() {
        let mut events = MakerEvents::default();
        let mut account = common::context(0.60, 0.60).execution;
        assert!(!events.observe_account(&account));
        account.timestamp_ns += 1;
        assert!(!events.observe_account(&account));
        account.yes_position_qty += 1.;
        account.rollback_no_qty = 1.;
        assert!(events.observe_account(&account));
        assert!(!events.observe_account(&account));
        account.rollback_no_qty = 0.;
        assert!(events.observe_account(&account));
        assert!(!events.observe_account(&account));
        account.unpaired_max_cost = Some(0.42);
        assert!(events.observe_account(&account));
        assert!(!events.observe_account(&account));
    }

    #[test]
    fn rejected_quotes_wait_for_relevant_changes_and_leave_collateral_for_the_other_side() {
        for (status, reason, retry_on_book) in [
            (OrderEventStatus::Rejected, "rejectedPostOnly", true),
            (OrderEventStatus::Canceled, "selfTradePrevention", true),
            (
                OrderEventStatus::Rejected,
                "predict_validation:create_order_min_order_value_not_met",
                false,
            ),
            (
                OrderEventStatus::Denied,
                "preparation_expired_or_invalid",
                false,
            ),
        ] {
            let mut events = MakerEvents::default();
            let mut strategy = pm_strategies::create_strategy(
                pm_strategies::SYMMETRIC_MAKER_V1,
                Some(pm_strategies::StrategyConfig::Maker(
                    pm_strategies::SymmetricMakerV1Config {
                        start_edge: 0.04,
                        ..Default::default()
                    },
                )),
            )
            .unwrap();
            let mut ctx = common::context(0.5, 0.5);
            ctx.execution.free_collateral = 2.5;
            let quote = strategy.decide(&ctx).unwrap().remove(0);
            assert_eq!(quote.outcome, Outcome::Yes);
            strategy.register_order("yes", &quote).unwrap();
            let mut update = common::update(status, "yes", 100);
            update.reason = reason.into();
            events
                .apply_update(&mut strategy, &update, Some(&quote))
                .unwrap();
            assert_eq!(events.order_changed, status == OrderEventStatus::Canceled);
            assert!(!events.resume_pending);
            for _ in 0..2 {
                ctx.market.timestamp_ns += 1;
                let intents = strategy.decide(&ctx).unwrap();
                assert_eq!(intents.len(), 1);
                assert_eq!(intents[0].outcome, Outcome::No);
            }
            ctx.market.yes_bid = 0.48;
            let next = strategy.decide(&ctx).unwrap().remove(0);
            assert_eq!(next.outcome == Outcome::Yes, retry_on_book, "{reason}");
            ctx.pricing = common::context(0.51, 0.51).pricing;
            let improved = strategy.decide(&ctx).unwrap().remove(0);
            assert_eq!(improved.outcome, Outcome::Yes);
            assert_ne!(improved.limit_price, quote.limit_price);
        }
    }

    #[test]
    fn transient_rejection_waits_for_resume_without_blocking_the_quote() {
        for reason in [
            "predict_rate_limit:too_many_requests",
            INSUFFICIENT_COLLATERAL,
            "predict_collateral_pending",
        ] {
            let mut strategy =
                pm_strategies::create_strategy(pm_strategies::SYMMETRIC_MAKER_V1, None).unwrap();
            let ctx = common::context(0.60, 0.60);
            let quote = strategy.decide(&ctx).unwrap().remove(0);
            strategy.register_order("yes", &quote).unwrap();
            let mut events = MakerEvents::default();
            let mut update = common::update(OrderEventStatus::Rejected, "yes", 100);
            update.reason = reason.into();
            events
                .apply_update(&mut strategy, &update, Some(&quote))
                .unwrap();
            assert!(!events.order_changed);
            assert!(events.resume_pending);
            assert!(!events.take_resume(false));
            assert!(events.take_resume(true));
            assert_eq!(strategy.decide(&ctx).unwrap(), [quote]);
        }
    }

    #[test]
    fn submission_recovery_triggers_once_even_without_a_tick() {
        let mut events = MakerEvents::default();
        assert!(!events.take_resume(true));
        assert!(!events.take_resume(false));
        assert!(!events.take_resume(false));
        assert!(events.take_resume(true));
        assert!(!events.take_resume(true));
    }

    #[tokio::test]
    async fn maintenance_reports_unknown_during_market_preparation_and_recovers() -> Result<()> {
        use pm_nautilus::venue::predict::orders::ExecutionMarket;
        use serde_json::json;

        let (mut session, dir) = super::super::session::tests::fixture(true, false);
        let mut config: RuntimeConfig = serde_json::from_value(json!({
            "venue":"predict", "modelKind":"har_fhs", "strategyName":"symmetric_maker_v2",
            "dataConfig":"unused", "rvArtifact":"unused", "pricingArtifact":"unused"
        }))?;
        config.state_dir = Some(dir.path().join("monitor"));
        let settings = crate::lifecycle::settings(&mut config)?;
        let assembly = crate::pricing_sources::PricingAssembly::for_runtime(&config);
        let now = 2_000_000_000;
        let expiry = 301_000_000_000i64;
        session.account.ready = true;
        session.account.updated_at_ns = now;
        let mut markets = BTreeMap::new();
        for id in ["100", "123"] {
            let venue = serde_json::from_value(json!({
                "slug":"btc","market_id":id,"category_id":"1","start_ns":1_000_000_000i64,
                "expiry_ns":expiry,"yes_id":"yes","no_id":"no","price_feed_id":1,
                "symbol":"btcusdt","decimal_precision":2,"trading_enabled":true
            }))?;
            markets.insert(
                id.into(),
                Market {
                    snapshots: assembly.assembler(instrument_map(&venue, 100_000., now)?)?,
                    adjustments: None,
                    strategy: pm_strategies::create_strategy(
                        &config.strategy_name,
                        Some(config.strategy_config()?),
                    )?,
                    maker: MakerEvents::default(),
                    decisions: 0,
                    candidates: 0,
                    initial_recorded: false,
                },
            );
        }
        let metadata = |id: u64| {
            ExecutionMarket::from_response(
                &json!({"id":id,"tradingStatus":"OPEN","feeRateBps":200,"decimalPrecision":2,
                "isNegRisk":false,"isYieldBearing":false,"outcomes":[
                    {"indexSet":1,"onChainId":(id*10+1).to_string()},
                    {"indexSet":2,"onChainId":(id*10+2).to_string()}]}),
                id,
                56,
                ["yes".into(), "no".into()],
                now,
                expiry,
            )
        };
        session.markets.insert("123".into(), metadata(123)?);
        session
            .account
            .positions
            .insert("1231".into(), alloy_primitives::U256::from(10u64.pow(18)));
        let check = |session: &super::super::session::Session| {
            maintenance_snapshot(&settings, "test", now, Some(session), &markets)
        };
        let during = check(&session)?;
        assert!(during.account_ready && during.unknown_risk);
        assert_eq!(during.next_boundary_ns, Some(expiry));
        assert_eq!(during.risks.len(), 1);
        assert!(during.risks[0].has_position);
        assert_eq!(during.risks[0].market_id, "123");
        assert!(!session.market_ready("100"));
        assert!(
            session
                .snapshot(&markets["100"].snapshots.instruments.context, now)
                .is_err()
        );
        session.markets.insert("100".into(), metadata(100)?);
        let after = check(&session)?;
        assert!(!after.unknown_risk);
        assert_eq!(after.risks.len(), 1);
        Ok(())
    }

    #[test]
    fn monitored_execution_needs_a_fresh_contact_in_this_process() {
        let timeout = Some(Duration::from_secs(30));
        let now = Instant::now();
        assert!(!monitor_stale(None, None));
        assert!(monitor_stale(timeout, None));
        assert!(!monitor_stale(timeout, Some(now)));
        assert!(monitor_stale(timeout, Some(now - Duration::from_secs(30))));
    }

    #[test]
    fn control_cannot_enable_execution_or_mutate_on_rejection() {
        let dir = tempfile::tempdir().unwrap();
        let mut config:RuntimeConfig=serde_json::from_value(serde_json::json!({"venue":"predict","dataConfig":"unused","rvArtifact":"unused","pricingArtifact":"unused","modelKind":"har_fhs"})).unwrap();
        config.state_dir = Some(dir.path().into());
        std::fs::write(
            dir.path().join("predict-observation.json"),
            serde_json::to_vec(&serde_json::json!({"venue":"predict","traderId":config.trader_id}))
                .unwrap(),
        )
        .unwrap();
        let mut settings = pm_control::Settings {
            schema_version: 1,
            revision: 0,
            trader_id: config.trader_id.clone(),
            symbol: config.symbol.clone(),
            strategy_name: config.strategy_name.clone(),
            strategy: pm_control::canonical(&config.strategy_name, config.strategy.clone())
                .unwrap(),
            gtc: None,
            order_submission_enabled: false,
            applied_at_ns: 1,
            request: None,
            restart_source: None,
        };
        let before = settings.clone();
        let mut markets = BTreeMap::new();
        let mut update = pm_control::Update {
            request_id: "predict-control".into(),
            expected_revision: 0,
            strategy_patch: None,
            gtc_patch: None,
            order_submission_enabled: Some(true),
        };
        assert!(
            apply_control(
                &mut config,
                &mut settings,
                &mut markets,
                &update,
                2,
                &None,
                "test",
                false
            )
            .is_err()
        );
        assert_eq!(settings, before);
        assert!(!dir.path().join("control").exists());
        assert!(!config.execution_available());
        update.order_submission_enabled = Some(false);
        apply_control(
            &mut config,
            &mut settings,
            &mut markets,
            &update,
            3,
            &None,
            "test",
            false,
        )
        .unwrap();
        assert_eq!(settings.revision, 1);
        assert!(!control_snapshot(&settings, "test", 3, None).execution_available);
        let mut saved = settings;
        saved.revision += 1;
        saved.order_submission_enabled = true;
        pm_control::save(&dir.path().join("control"), &saved).unwrap();
        assert!(crate::control::restore(&mut config).is_err());
        assert!(!config.order_submission_enabled);

        config.predict_execution = serde_json::from_value(serde_json::json!({
            "enabled": true,
            "dryRun": false,
            "network": "mainnet",
            "chainId": 56,
            "apiBaseUrl": "https://api.predict.fun",
            "walletAddress": "0x7E5F4552091A69125d5DfCb7b8C2659029395Bdf",
            "stateDir": dir.path().join("execution")
        }))
        .unwrap();
        let mut settings = saved;
        for enabled in [true, false] {
            let update = pm_control::Update {
                request_id: format!("submission-{enabled}"),
                expected_revision: settings.revision,
                strategy_patch: None,
                gtc_patch: None,
                order_submission_enabled: Some(enabled),
            };
            apply_control(
                &mut config,
                &mut settings,
                &mut markets,
                &update,
                4,
                &None,
                "test",
                true,
            )
            .unwrap();
            assert_eq!(settings.order_submission_enabled, enabled);
            assert_eq!(config.order_submission_enabled, enabled);
            let applied = settings
                .applied_record("control_applied", "test", 4)
                .unwrap();
            let decoded = pm_contracts::monitoring::AppliedSettings::from_record(&applied).unwrap();
            assert_eq!(decoded.timestamp_ns, Some(4));
            assert_eq!(decoded.submission_enabled, enabled);
        }
    }
}
