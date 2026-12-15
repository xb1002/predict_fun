//! 因子新增契约不改变 canonical 事件的序列化与时间字段语义。
use crate::{CanonicalEvent, ContractError, Result, Validate};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

fn ensure(valid: bool, message: &'static str) -> Result<()> {
    if valid {
        Ok(())
    } else {
        Err(ContractError::invalid("factor", message))
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InputKind {
    Bbo,
    Book,
    Trade,
    Bar,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InputKey {
    pub source: String,
    pub instrument: String,
    pub kind: InputKind,
    #[serde(default)]
    pub period_ns: Option<i64>,
}

impl Validate for InputKey {
    fn validate(&self) -> Result<()> {
        ensure(
            !self.source.is_empty() && !self.instrument.is_empty(),
            "factor input identity is empty",
        )?;
        ensure(
            match self.kind {
                InputKind::Bar => self.period_ns.is_some_and(|p| p > 0),
                _ => self.period_ns.is_none(),
            },
            "only Bar requires a positive period",
        )
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Window {
    Latest,
    Time(i64),
    Rows(usize),
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Sampling {
    pub interval_ns: i64,
    #[serde(default)]
    pub phase_ns: i64,
    pub max_age_ns: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InputRequirement {
    pub key: InputKey,
    pub window: Window,
    #[serde(default)]
    pub sampling: Option<Sampling>,
    #[serde(default)]
    pub depth: usize,
    #[serde(default)]
    pub require_sizes: bool,
}

impl Validate for InputRequirement {
    fn validate(&self) -> Result<()> {
        self.key.validate()?;
        ensure(
            match self.window {
                Window::Latest => self.sampling.is_none(),
                Window::Time(n) => n > 0,
                Window::Rows(n) => n > 0,
            },
            "invalid factor window",
        )?;
        if let Some(s) = &self.sampling {
            ensure(
                self.key.kind != InputKind::Trade,
                "Trade cannot be downsampled",
            )?;
            ensure(
                s.interval_ns > 0
                    && s.phase_ns >= 0
                    && s.phase_ns < s.interval_ns
                    && s.max_age_ns >= 0,
                "invalid sampling grid",
            )?;
        }
        ensure(
            self.depth == 0 || matches!(self.key.kind, InputKind::Book | InputKind::Bbo),
            "depth requires a book input",
        )
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputeMode {
    Tick,
    Interval {
        interval_ns: i64,
        phase_ns: i64,
        clock_input: InputKey,
    },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FactorDefinition {
    pub id: String,
    pub version: String,
    #[serde(default)]
    pub parameters: BTreeMap<String, f64>,
    pub inputs: Vec<InputRequirement>,
    pub compute: ComputeMode,
    #[serde(default)]
    pub warmup_ns: i64,
    pub repair_horizon_ns: i64,
    pub max_age_ns: i64,
}

impl Validate for FactorDefinition {
    fn validate(&self) -> Result<()> {
        ensure(
            !self.id.is_empty() && !self.version.is_empty(),
            "factor identity is empty",
        )?;
        ensure(!self.inputs.is_empty(), "factor requires inputs")?;
        ensure(
            self.parameters.values().all(|v| v.is_finite()),
            "factor parameters must be finite",
        )?;
        ensure(
            self.warmup_ns >= 0 && self.repair_horizon_ns >= 0 && self.max_age_ns > 0,
            "invalid factor retention or freshness",
        )?;
        for input in &self.inputs {
            input.validate()?;
        }
        if let ComputeMode::Interval {
            interval_ns,
            phase_ns,
            clock_input,
        } = &self.compute
        {
            ensure(
                *interval_ns > 0 && *phase_ns >= 0 && *phase_ns < *interval_ns,
                "invalid computation grid",
            )?;
            ensure(
                self.inputs.iter().any(|i| &i.key == clock_input),
                "clock input is not declared",
            )?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeBasis {
    Server,
    Receive,
}
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BookBatch {
    pub instrument: String,
    pub source_time_ns: i64,
    pub received_ns: i64,
    pub first_sequence: u64,
    pub last_sequence: u64,
    pub events: std::sync::Arc<[CanonicalEvent]>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FactorRecord {
    pub key: InputKey,
    pub event: CanonicalEvent,
    pub source_time_ns: i64,
    pub time_basis: TimeBasis,
    pub epoch: u64,
    #[serde(default)]
    pub sequence: Option<u64>,
    #[serde(default)]
    pub bid_size: Option<f64>,
    #[serde(default)]
    pub ask_size: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub book_batch: Option<BookBatch>,
}

impl FactorRecord {
    pub fn id(&self) -> &str {
        &self.event.envelope().event_id
    }
    pub fn received_ns(&self) -> i64 {
        self.event.envelope().ts_init_ns
    }
}

impl Validate for FactorRecord {
    fn validate(&self) -> Result<()> {
        self.key.validate()?;
        // canonical v1 的二元市场价格上限保持原样；现货载荷在因子边界单独校验。
        let positive_price = |p: f64, q: f64| p.is_finite() && p > 0.0 && q.is_finite() && q >= 0.0;
        match &self.event {
            CanonicalEvent::OrderBookSnapshot(v) if self.key.source == "binance_depth" => {
                v.envelope.validate()?;
                ensure(
                    v.envelope.kind == crate::EventKind::OrderBookSnapshot
                        && v.bids
                            .iter()
                            .chain(&v.asks)
                            .all(|l| positive_price(l.price, l.quantity)),
                    "invalid spot book",
                )?;
            }
            CanonicalEvent::OrderBookDelta(v) if self.key.source == "binance_depth" => {
                v.envelope.validate()?;
                ensure(
                    v.envelope.kind == crate::EventKind::OrderBookDelta
                        && positive_price(v.price, v.quantity),
                    "invalid spot delta",
                )?;
            }
            CanonicalEvent::Trade(v) if self.key.source == "binance_trade" => {
                v.envelope.validate()?;
                ensure(
                    v.envelope.kind == crate::EventKind::Trade
                        && positive_price(v.price, v.quantity)
                        && v.quantity > 0.0,
                    "invalid spot trade",
                )?;
            }
            _ => self.event.validate()?,
        }
        ensure(
            self.source_time_ns > 0 && self.time_basis == TimeBasis::Server,
            "factor input requires server time",
        )?;
        ensure(
            !self.event.envelope().server_time_source.contains("receive"),
            "receive-time event cannot claim server-time capability",
        )?;
        if self.key.kind != InputKind::Bar {
            ensure(
                self.source_time_ns == self.event.envelope().ts_event_ns,
                "factor source time differs from canonical event time",
            )?;
        }
        let (kind, instrument) = match &self.event {
            CanonicalEvent::Quote(v) => (InputKind::Bbo, &v.instrument_id),
            CanonicalEvent::OrderBookSnapshot(v) => (InputKind::Book, &v.instrument_id),
            CanonicalEvent::OrderBookDelta(v) => (InputKind::Book, &v.instrument_id),
            CanonicalEvent::Trade(v) => (InputKind::Trade, &v.instrument_id),
            CanonicalEvent::Bar(v) => (InputKind::Bar, &v.instrument_id),
            _ => return ensure(false, "unsupported factor event"),
        };
        ensure(
            kind == self.key.kind
                && instrument == &self.key.instrument
                && self.event.envelope().source == self.key.source,
            "factor input does not match event identity",
        )?;
        ensure(
            [self.bid_size, self.ask_size]
                .into_iter()
                .flatten()
                .all(|v| v.is_finite() && v >= 0.0),
            "invalid BBO sizes",
        )?;
        if let Some(batch) = &self.book_batch {
            ensure(
                self.key.kind == InputKind::Book
                    && batch.instrument == self.key.instrument
                    && batch.source_time_ns == self.source_time_ns
                    && batch.first_sequence <= batch.last_sequence
                    && self.sequence == Some(batch.last_sequence),
                "invalid book batch sequence",
            )?;
            for e in batch.events.iter() {
                ensure(
                    matches!(e, CanonicalEvent::OrderBookDelta(d) if d.instrument_id == self.key.instrument && d.envelope.ts_event_ns == self.source_time_ns && positive_price(d.price,d.quantity)),
                    "book batch is not atomic",
                )?;
            }
        }
        if self.key.kind == InputKind::Bar {
            ensure(
                self.source_time_ns as i128
                    == self.event.envelope().ts_event_ns as i128
                        + self.key.period_ns.unwrap() as i128,
                "Bar availability must be its server close boundary",
            )?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FactorInput {
    Append(Vec<FactorRecord>),
    ReplaceRange {
        key: InputKey,
        from_ns: i64,
        records: Vec<FactorRecord>,
        epoch: u64,
    },
    ContinuityLost {
        key: InputKey,
        epoch: u64,
        reason: String,
    },
    Recovered {
        key: InputKey,
        epoch: u64,
        complete_from_ns: i64,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FactorStatus {
    WarmingUp,
    Ready,
    Missing,
    Rebuilding,
    Stale,
    Invalid,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FactorResult {
    pub factor_id: String,
    pub definition_version: String,
    pub run_id: String,
    pub value: Option<f64>,
    pub as_of: Option<i64>,
    pub computed_at: Option<i64>,
    pub revision: u64,
    pub source_epoch: Vec<(InputKey, u64)>,
    pub status: FactorStatus,
    pub reason: Option<String>,
    #[serde(default)]
    pub reason_code: Option<FactorReason>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FactorReason {
    UndefinedValue,
    Warmup,
    SourceBlocked,
    Repairing,
    SourceStale,
    ComputationError,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameBoundary {
    Interval,
    Bar,
}

fn default_pending_frames() -> usize {
    2
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FactorReadGroup {
    pub id: String,
    /// 完整定义绑定，避免同名同版本但参数不同的输入被误用。
    pub members: Vec<FactorDefinition>,
    pub boundary: FrameBoundary,
    #[serde(default = "default_pending_frames")]
    pub pending_capacity: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FactorLookup {
    Unknown,
    Pending,
    Available,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct FactorRead {
    pub factor_id: String,
    pub lookup: FactorLookup,
    pub result: Option<std::sync::Arc<FactorResult>>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct FactorBatch {
    pub run_id: String,
    pub observation: u64,
    pub items: Vec<FactorRead>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FactorInputToken {
    pub run_id: String,
    pub group_id: String,
    pub input_generation: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct FactorFrame {
    pub token: FactorInputToken,
    pub frame_seq: u64,
    pub as_of: i64,
    pub revision: u64,
    pub members: Vec<std::sync::Arc<FactorResult>>,
    pub source_epoch: Vec<(InputKey, u64)>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct FactorFrameView {
    pub lookup: FactorLookup,
    pub token: Option<FactorInputToken>,
    pub frame: Option<std::sync::Arc<FactorFrame>>,
    pub status: Option<FactorStatus>,
    pub pending_frames: usize,
    pub skipped_frames: u64,
}

impl Validate for FactorResult {
    fn validate(&self) -> Result<()> {
        ensure(
            self.value.is_none_or(f64::is_finite),
            "factor result must be finite",
        )?;
        ensure(
            self.status != FactorStatus::Ready
                || (self.value.is_some() && self.as_of.is_some() && self.computed_at.is_some()),
            "READY requires a computed value",
        )?;
        ensure(
            self.status == FactorStatus::Ready || self.value.is_none(),
            "unavailable result cannot expose an active value",
        )?;
        ensure(
            self.status != FactorStatus::Missing
                || (self.as_of.is_some()
                    && self.computed_at.is_some()
                    && self.reason_code == Some(FactorReason::UndefinedValue)),
            "MISSING requires a completed point and an explicit numerical reason",
        )
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FactorSubscription {
    pub factor_id: String,
    pub consumer_id: String,
    pub publish_interval_ns: i64,
    #[serde(default)]
    pub phase_ns: i64,
}

impl Validate for FactorSubscription {
    fn validate(&self) -> Result<()> {
        ensure(
            !self.factor_id.is_empty() && !self.consumer_id.is_empty(),
            "empty factor subscription",
        )?;
        ensure(
            self.publish_interval_ns > 0
                && self.phase_ns >= 0
                && self.phase_ns < self.publish_interval_ns,
            "invalid publication grid",
        )
    }
}

impl Validate for FactorInput {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Append(records) => {
                ensure(!records.is_empty(), "empty factor batch")?;
                records.validate()
            }
            Self::ReplaceRange {
                key,
                from_ns,
                records,
                epoch,
            } => {
                key.validate()?;
                ensure(*from_ns > 0, "invalid revision boundary")?;
                records.validate()?;
                ensure(
                    records.iter().all(|r| {
                        &r.key == key && r.epoch == *epoch && r.source_time_ns >= *from_ns
                    }),
                    "replacement outside declared input or range",
                )
            }
            Self::ContinuityLost { key, reason, .. } => {
                key.validate()?;
                ensure(!reason.is_empty(), "continuity loss requires a reason")
            }
            Self::Recovered {
                key,
                complete_from_ns,
                ..
            } => {
                key.validate()?;
                ensure(*complete_from_ns > 0, "invalid coverage boundary")
            }
        }
    }
}
