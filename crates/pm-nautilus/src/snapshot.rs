use crate::mapping::{InstrumentMap, map_event};
use crate::market_quotes::{BookQuotePolicy, BookSnapshot, BookState};
use crate::pricing_input::PricingPriceStream;
use anyhow::{Result, ensure};
use nautilus_model::instruments::Instrument;
use pm_contracts::{BookFreshness, CanonicalEvent, MarketSnapshot};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const NS: i64 = 1_000_000_000;
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SnapshotConfig {
    pub max_bbo_age_ns: i64,
    pub max_book_age_ns: i64,
    pub pricing_horizon_lag_ns: i64,
}
impl Default for SnapshotConfig {
    fn default() -> Self {
        Self {
            max_bbo_age_ns: 5 * NS,
            max_book_age_ns: 5 * NS,
            pricing_horizon_lag_ns: 0,
        }
    }
}
impl From<&SnapshotConfig> for pm_pricing::pricing_input::PricingConfig {
    fn from(value: &SnapshotConfig) -> Self {
        Self {
            max_bbo_age_ns: value.max_bbo_age_ns,
        }
    }
}
impl From<SnapshotConfig> for pm_pricing::pricing_input::PricingConfig {
    fn from(value: SnapshotConfig) -> Self {
        Self::from(&value)
    }
}
#[derive(Clone, Debug)]
pub struct SnapshotAssembler {
    pub last_unavailable_reason: Option<&'static str>,
    pub instruments: InstrumentMap,
    pub config: SnapshotConfig,
    pending: BTreeMap<(i64, u64), PendingInput>,
    serial: u64,
    now: Option<i64>,
    pricing_input: PricingPriceStream,
    market_quotes: BookState,
    triggered: bool,
    last_trigger_received_ns: Option<i64>,
    last_trigger_received_mono_ns: Option<u64>,
    resolved: bool,
    model_events: Vec<CanonicalEvent>,
}
#[derive(Clone, Debug)]
// 原有队列直接保存 CanonicalEvent；保留内联存储，避免每条行情额外堆分配。
#[allow(clippy::large_enum_variant)]
enum PendingInput {
    Event(CanonicalEvent, Option<u64>),
    Freshness(BookFreshness),
}
pub use crate::market_quotes::{EvaluationQuote, NotificationBbo};
impl SnapshotAssembler {
    /// 与 Python 通知一致，将较新的 NO 盘口映射成 YES；不推进行情状态。
    pub fn notification_bbo(&self) -> Option<NotificationBbo> {
        self.market_quotes.notification_bbo(&self.instruments)
    }

    /// Returns whether the venue has published a terminal resolution for this market.
    ///
    /// Resolution is kept separate from the expiry timestamp: an expired market may still
    /// require order reconciliation until the venue emits its settlement event.
    pub fn is_resolved(&self) -> bool {
        self.resolved
    }

    /// Restores the venue resolution marker from a runtime checkpoint.
    pub fn set_resolved(&mut self, resolved: bool) {
        self.resolved = resolved;
    }
    /// 读取已应用的 YES 盘口；不推进时钟、不消耗策略触发器。
    pub fn evaluation_quote(&self) -> Option<EvaluationQuote> {
        self.market_quotes.evaluation_quote(&self.instruments)
    }
    pub fn new(instruments: InstrumentMap, config: SnapshotConfig) -> Result<Self> {
        Self::with_book_policy(instruments, config, BookQuotePolicy::default())
    }
    pub fn with_book_policy(
        instruments: InstrumentMap,
        config: SnapshotConfig,
        policy: BookQuotePolicy,
    ) -> Result<Self> {
        ensure!(config.pricing_horizon_lag_ns >= 0, "negative pricing lag");
        ensure!(
            config.max_bbo_age_ns >= 0 && config.max_book_age_ns >= 0,
            "invalid freshness policy"
        );
        let pricing_input = PricingPriceStream::new(
            instruments.context.symbol.clone(),
            instruments.spot_id.to_string(),
            config.clone(),
        )?;
        Ok(Self {
            last_unavailable_reason: None,
            instruments,
            config,
            pending: BTreeMap::new(),
            serial: 0,
            now: None,
            pricing_input,
            market_quotes: BookState::new(policy),
            triggered: false,
            last_trigger_received_ns: None,
            last_trigger_received_mono_ns: None,
            resolved: false,
            model_events: vec![],
        })
    }
    pub fn ingest(&mut self, event: CanonicalEvent) -> Result<()> {
        self.ingest_with_received_mono(event, None)
    }

    pub fn ingest_with_received_mono(
        &mut self,
        event: CanonicalEvent,
        received_mono_ns: Option<u64>,
    ) -> Result<()> {
        map_event(&self.instruments, &event)?;
        let visible = event.envelope().ts_init_ns.max(self.now.unwrap_or(0));
        self.pending.insert(
            (visible, self.serial),
            PendingInput::Event(event, received_mono_ns),
        );
        self.serial += 1;
        Ok(())
    }
    /// 来自订单簿原子重建后的通知，只更新YES有效时钟，不触发定价或重置处理预算。
    pub fn ingest_book_freshness(&mut self, update: BookFreshness) -> Result<()> {
        let id = self.instruments.resolve(&update.instrument_id)?.0;
        if id != self.instruments.yes.id() {
            return Ok(());
        }
        let visible = update.received_ns.max(self.now.unwrap_or(0));
        self.pending
            .insert((visible, self.serial), PendingInput::Freshness(update));
        self.serial += 1;
        Ok(())
    }
    pub fn receive_book_freshness(&mut self, update: BookFreshness) -> Result<()> {
        let now = update.received_ns.max(self.now.unwrap_or(0));
        self.ingest_book_freshness(update)?;
        self.advance(now)
    }
    pub fn advance(&mut self, now: i64) -> Result<()> {
        ensure!(
            now >= 0 && self.now.is_none_or(|t| now >= t),
            "snapshot clock moved backwards"
        );
        while self
            .pending
            .first_key_value()
            .is_some_and(|(key, _)| key.0 <= now)
        {
            let ((visible, _), event) = self.pending.pop_first().unwrap();
            match event {
                PendingInput::Event(event, received_mono_ns) => {
                    self.apply(event, visible, received_mono_ns)?
                }
                PendingInput::Freshness(update) => {
                    self.market_quotes
                        .receive_freshness(&self.instruments, update);
                }
            }
        }
        self.now = Some(now);
        Ok(())
    }
    fn apply(
        &mut self,
        event: CanonicalEvent,
        _visible: i64,
        received_mono_ns: Option<u64>,
    ) -> Result<()> {
        let visible = event.envelope().ts_init_ns;
        if matches!(event, CanonicalEvent::Bar(_)) {
            self.model_events.push(event.clone());
        }
        match event {
            CanonicalEvent::Quote(mut q) => {
                let id = self.instruments.resolve(&q.instrument_id)?.0;
                if id == self.instruments.spot_id {
                    q.instrument_id = id.to_string();
                    if !self.pricing_input.receive_quote(&q, visible)? {
                        return Ok(());
                    }
                } else if !self
                    .market_quotes
                    .receive_quote(&self.instruments, q, visible)?
                {
                    return Ok(());
                }
                self.triggered = true;
                self.last_trigger_received_ns = Some(visible);
                self.last_trigger_received_mono_ns = received_mono_ns;
            }
            CanonicalEvent::OraclePrice(o) => {
                ensure!(
                    crate::mapping::oracle_matches(&o.symbol, &self.instruments.context.symbol),
                    "oracle symbol mismatch"
                );
            }
            CanonicalEvent::OrderBookSnapshot(s) => {
                if self
                    .market_quotes
                    .receive_snapshot(&self.instruments, s, visible)?
                {
                    self.triggered = true;
                    self.last_trigger_received_ns = Some(visible);
                    self.last_trigger_received_mono_ns = received_mono_ns;
                }
            }
            CanonicalEvent::OrderBookDelta(d) => {
                self.market_quotes
                    .receive_delta(&self.instruments, d, visible)?;
            }
            CanonicalEvent::MarketResolved(r) => {
                ensure!(
                    self.instruments.accepts_resolution(&r),
                    "resolution market mismatch"
                );
                self.resolved = true;
            }
            _ => {}
        }
        Ok(())
    }
    pub fn drain_model_events(&mut self) -> Vec<CanonicalEvent> {
        std::mem::take(&mut self.model_events)
    }
    pub fn take_trigger(&mut self) -> bool {
        std::mem::take(&mut self.triggered)
    }
    /// 真正触发决策的消息接收时间；不使用报价快照时间或消费时间替代。
    pub fn last_trigger_received_ns(&self) -> Option<i64> {
        self.last_trigger_received_ns
    }

    /// 同进程单调时钟的行情接收时刻，用于准确计算 receive→POST 延迟。
    pub fn last_trigger_received_mono_ns(&self) -> Option<u64> {
        self.last_trigger_received_mono_ns
    }
    pub fn yes_book_freshness(&self) -> Option<&BookFreshness> {
        self.market_quotes.yes_clock()
    }
    /// 行情门禁使用当前墙钟，独立于报价发布时刻及本地3ms处理预算。
    pub fn market_data_unavailable_reason(&self, now: i64) -> Option<&'static str> {
        if now >= self.instruments.context.expiry_ns || self.resolved {
            return Some("market_expired");
        }
        if let Some(reason) = self
            .pricing_input
            .unavailable_reason(now, self.config.max_bbo_age_ns)
        {
            return Some(reason);
        }
        self.market_quotes
            .unavailable_reason(&self.instruments, now, self.config.max_book_age_ns)
    }
    pub fn inherit_spot_history(&mut self, other: &Self) -> Result<()> {
        self.pricing_input.inherit_history(&other.pricing_input)
    }
    pub fn inherit_price_stream(&mut self, history: &PricingPriceStream) -> Result<()> {
        self.pricing_input.inherit_history(history)
    }
    pub fn enable_depth_filter(&mut self, half_life_ms: u64) {
        self.pricing_input
            .enable_depth_filter(self.instruments.context.start_ns, half_life_ms);
    }
    pub fn price_stream(&self) -> &PricingPriceStream {
        &self.pricing_input
    }
    pub fn receive(&mut self, event: CanonicalEvent) -> Result<()> {
        let now = event.envelope().ts_init_ns.max(self.now.unwrap_or(0));
        self.ingest(event)?;
        self.advance(now)
    }
    pub fn snapshot(&mut self, now: i64) -> Result<Option<MarketSnapshot>> {
        self.snapshot_for_decision(now, false)
    }
    pub fn snapshot_for_decision(
        &mut self,
        now: i64,
        execution_trigger: bool,
    ) -> Result<Option<MarketSnapshot>> {
        self.last_unavailable_reason = None;
        self.advance(now)?;
        if self.resolved {
            self.last_unavailable_reason = Some("market_resolved");
            return Ok(None);
        }
        let books = match self.market_quotes.snapshot(&self.instruments) {
            Ok(books) => books,
            Err(reason) => {
                self.last_unavailable_reason = Some(reason);
                return Ok(None);
            }
        };
        let Some(latest) = self.pricing_input.latest_spot() else {
            self.last_unavailable_reason = Some("spot_missing");
            return Ok(None);
        };
        // 执行事件按本次决策时刻计算剩余期限和数据年龄，保留原始行情时间。
        let timestamp = if execution_trigger {
            now
        } else {
            books.timestamp.max(latest.received)
        };
        if let Some(reason) = self.market_data_unavailable_reason(now) {
            self.last_unavailable_reason = Some(reason);
            return Ok(None);
        }
        Ok(Some(self.assemble(timestamp, latest.obi, books)))
    }

    /// 仅在合约盘口不可用时补算模型概率。调用方已 advance，不能消耗交易触发器。
    pub fn snapshot_for_pricing_only(
        &self,
        now: i64,
        market_trigger: bool,
    ) -> Option<(MarketSnapshot, &'static str)> {
        let c = &self.instruments.context;
        if self.resolved
            || !(c.start_ns..c.expiry_ns).contains(&now)
            || self
                .pricing_input
                .unavailable_reason(now, self.config.max_bbo_age_ns)
                .is_some()
        {
            return None;
        }
        let reason = self
            .market_quotes
            .unavailable_reason(&self.instruments, now, self.config.max_book_age_ns)
            .or_else(|| self.market_quotes.snapshot(&self.instruments).err())?;
        let latest = self.pricing_input.latest_spot()?;
        let timestamp = if market_trigger {
            latest
                .received
                .max(self.market_quotes.latest_visible().unwrap_or_default())
        } else {
            now
        };
        // 缺失侧沿用 0，丢弃两边深度与过期中价，不能拿旧盘口更新偏差。
        (c.start_ns..=now).contains(&timestamp).then(|| {
            (
                self.assemble(timestamp, latest.obi, BookSnapshot::default()),
                reason,
            )
        })
    }

    fn assemble(
        &self,
        timestamp: i64,
        spot_obi: Option<f32>,
        books: BookSnapshot,
    ) -> MarketSnapshot {
        let c = &self.instruments.context;
        let input = self.pricing_input.snapshot(timestamp);
        let BookSnapshot {
            yes_bid,
            yes_ask,
            no_bid,
            no_ask,
            book_time,
            book_source,
            ..
        } = books;
        MarketSnapshot {
            timestamp_ns: timestamp,
            symbol: c.symbol.clone(),
            market_id: c.market_id.clone(),
            yes_instrument_id: c.yes_instrument_id.clone(),
            no_instrument_id: c.no_instrument_id.clone(),
            expiry_ns: c.expiry_ns,
            spot: input.spot,
            spot_obi,
            strike: c.strike,
            yes_bid_depth: books.yes_bid_depth,
            no_bid_depth: books.no_bid_depth,
            yes_bid,
            yes_ask,
            no_bid,
            no_ask,
            pricing_horizon_lag_ns: self.config.pricing_horizon_lag_ns,
            spot_timestamp_ns: input.spot_timestamp_ns,
            spot_age_ns: input.spot_age_ns,
            book_timestamp_ns: book_time,
            book_age_ns: (timestamp - book_time).max(timestamp - book_source).max(0),
            elapsed_seconds: (timestamp - c.start_ns) as f64 / NS as f64,
            tick_size: c.tick_size,
            quantity_increment: c.quantity_increment,
            min_order_quantity: c.min_order_quantity,
        }
    }
}
