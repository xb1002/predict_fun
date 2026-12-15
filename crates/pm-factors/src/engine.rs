use crate::{
    store::{
        Change, DataView, Position, SharedDataStore, compare_position, grid_at_or_after,
        grid_at_or_before, position,
    },
    *,
};
use std::{
    collections::{BTreeMap, VecDeque},
    time::Instant,
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Repair {
    Recompute,
    Replay,
    Rewarm,
}
#[derive(Clone, Default)]
pub struct FactorState {
    pub values: Vec<f64>,
    pub time: Option<i64>,
}
pub trait Factor: Send {
    /// 仅从共享窗口计算的因子不需要逐条调用空 consume。
    fn consumes_inputs(&self) -> bool {
        true
    }
    fn consume(&mut self, _record: &FactorRecord, _view: DataView<'_>) -> Result<()> {
        Ok(())
    }
    fn compute(&mut self, view: DataView<'_>) -> Result<Option<f64>>;
    fn warmed_up(&self, _as_of: i64) -> bool {
        true
    }
    fn reset(&mut self);
    fn repair(&mut self, _from_ns: i64, _view: DataView<'_>) -> Result<Repair> {
        Ok(Repair::Recompute)
    }
    fn checkpoint(&self) -> Option<FactorState> {
        None
    }
    fn restore(&mut self, _state: &FactorState) -> Result<()> {
        Err(Error("factor does not support checkpoints".into()))
    }
}
#[derive(Clone, Default, Debug)]
pub struct FactorMetrics {
    pub consumed: u64,
    pub calculations: u64,
    pub repairs: u64,
    pub errors: u64,
    pub compute_ns: u64,
    pub repair_ns: u64,
    pub lag_ns: i64,
}
pub use crate::cache::{CacheHandle, FactorSelection};
#[derive(Clone, Debug, PartialEq)]
pub struct InputStamp(pub Vec<(InputKey, u64, u64)>);
struct Checkpoint {
    at: i64,
    state: FactorState,
    cursors: BTreeMap<InputKey, Position>,
    epochs: Vec<(InputKey, u64)>,
}
struct Slot {
    factor: Box<dyn Factor>,
    cursors: BTreeMap<InputKey, Position>,
    checkpoints: VecDeque<Checkpoint>,
    next: Option<i64>,
    last: Option<i64>,
    target: Option<i64>,
    dirty: Option<i64>,
    replay_until: Option<i64>,
    warmup_start: Option<i64>,
    queued: bool,
    metrics: FactorMetrics,
}
pub struct FactorEngine {
    pub plan: CompiledPlan,
    pub store: SharedDataStore,
    slots: Vec<Slot>,
    ready: VecDeque<usize>,
    cache: CacheHandle,
    run_id: String,
    active: Vec<bool>,
    demand_generation: u64,
}
impl FactorEngine {
    pub fn new(
        plan: CompiledPlan,
        factors: Vec<Box<dyn Factor>>,
        capacity: usize,
        run_id: String,
    ) -> Result<Self> {
        ensure(
            plan.definitions.len() == factors.len(),
            "factor implementation count mismatch",
        )?;
        ensure(!run_id.is_empty(), "run identity is required")?;
        let store = SharedDataStore::new(&plan, capacity)?;
        let slots = factors
            .into_iter()
            .map(|factor| Slot {
                factor,
                cursors: BTreeMap::new(),
                checkpoints: VecDeque::new(),
                next: None,
                last: None,
                target: None,
                dirty: None,
                replay_until: None,
                warmup_start: None,
                queued: false,
                metrics: FactorMetrics::default(),
            })
            .collect();
        let cache = CacheHandle::new(&plan, &run_id);
        let mut engine = Self {
            active: vec![true; plan.definitions.len()],
            demand_generation: 0,
            plan,
            store,
            slots,
            ready: VecDeque::new(),
            cache,
            run_id,
        };
        for i in 0..engine.slots.len() {
            engine.set_status(i, FactorStatus::WarmingUp, "awaiting source data");
        }
        Ok(engine)
    }
    pub fn cache(&self) -> CacheHandle {
        self.cache.clone()
    }
    pub fn metrics(&self) -> Vec<(&str, FactorMetrics)> {
        self.plan
            .definitions
            .iter()
            .zip(&self.slots)
            .map(|(d, s)| (d.id.as_str(), s.metrics.clone()))
            .collect()
    }
    pub fn pending(&self) -> bool {
        !self.ready.is_empty() || self.cache.demand_changed(self.demand_generation)
    }
    fn refresh_demand(&mut self) {
        let Some((generation, active)) = self.cache.demand_since(self.demand_generation) else {
            return;
        };
        self.demand_generation = generation;
        for (id, enabled) in active.iter().copied().enumerate() {
            if enabled == self.active[id] {
                continue;
            }
            self.active[id] = enabled;
            if !enabled {
                self.slots[id].queued = false;
                self.set_status(id, FactorStatus::Stale, "factor not requested");
                continue;
            }
            // 重新消费共享历史；窗口型因子直接在最新点重算，递推因子仍按原契约预热。
            let s = &mut self.slots[id];
            s.factor.reset();
            s.cursors.clear();
            s.checkpoints.clear();
            s.next = None;
            s.last = None;
            s.dirty = None;
            s.replay_until = None;
            s.warmup_start = None;
            let d = &self.plan.definitions[id];
            s.target = match &d.compute {
                ComputeMode::Tick => d
                    .inputs
                    .iter()
                    .filter_map(|i| self.store.inputs[&i.key].progress)
                    .max(),
                ComputeMode::Interval {
                    interval_ns,
                    phase_ns,
                    clock_input,
                } => self.store.inputs[clock_input]
                    .progress
                    .map(|p| grid_at_or_before(p, *interval_ns, *phase_ns)),
            };
            self.queue(id);
        }
        self.ready.retain(|id| self.active[*id]);
    }
    pub fn stamp(&self, id: usize) -> InputStamp {
        InputStamp(
            self.plan.definitions[id]
                .inputs
                .iter()
                .map(|i| {
                    let h = &self.store.inputs[&i.key];
                    (i.key.clone(), h.epoch, h.revision)
                })
                .collect(),
        )
    }
    pub fn ingest(&mut self, input: &FactorInput) -> Result<()> {
        self.refresh_demand();
        let changes = match self.store.apply(input) {
            Ok(changes) => changes,
            Err(e) => {
                let keys: Vec<_> = match input {
                    FactorInput::Append(rs) => rs.iter().map(|r| r.key.clone()).collect(),
                    FactorInput::ReplaceRange { key, .. }
                    | FactorInput::ContinuityLost { key, .. }
                    | FactorInput::Recovered { key, .. } => vec![key.clone()],
                };
                for key in keys {
                    if let Some(h) = self.store.inputs.get_mut(&key) {
                        h.blocked = Some(e.0.clone());
                        h.revision += 1;
                    }
                    if let Some(ids) = self.plan.dependents.get(&key).cloned() {
                        for id in ids {
                            self.slots[id].metrics.errors += 1;
                            self.set_status(id, FactorStatus::Invalid, &e.0);
                        }
                    }
                }
                return Err(e);
            }
        };
        for change in changes {
            self.changed(change);
        }
        Ok(())
    }
    fn changed(&mut self, change: Change) {
        let ids = self.plan.dependents[&change.key].clone();
        for id in ids {
            if !self.active[id] {
                continue;
            }
            let slot = &mut self.slots[id];
            if change.lost {
                slot.factor.reset();
                slot.cursors.clear();
                slot.checkpoints.clear();
                slot.next = None;
                slot.dirty = None;
                slot.replay_until = slot.last.or(slot.replay_until);
                slot.last = None;
                slot.warmup_start = None;
                let blocked = self.store.inputs[&change.key].blocked.clone();
                self.set_status(
                    id,
                    if blocked.is_some() {
                        FactorStatus::Invalid
                    } else {
                        FactorStatus::WarmingUp
                    },
                    blocked.as_deref().unwrap_or("source recovered; rewarming"),
                );
            } else if slot.last.is_some_and(|last| change.from_ns <= last) || change.revised {
                // 单源逐笔成交按完整游标递增时，同一时间戳的新成交可以直接续算。
                let def = &self.plan.definitions[id];
                let ordered_tick = !change.revised
                    && slot.last == Some(change.from_ns)
                    && change.key.kind == InputKind::Trade
                    && def.inputs.len() == 1
                    && matches!(def.compute, ComputeMode::Tick);
                if !ordered_tick {
                    slot.dirty = Some(slot.dirty.unwrap_or(change.from_ns).min(change.from_ns));
                }
                self.set_status(id, FactorStatus::Rebuilding, "input history revised");
            }
            let def = &self.plan.definitions[id];
            let target = match &def.compute {
                ComputeMode::Tick => def
                    .inputs
                    .iter()
                    .filter_map(|i| self.store.inputs[&i.key].progress)
                    .max(),
                ComputeMode::Interval {
                    interval_ns,
                    phase_ns,
                    clock_input,
                } => self.store.inputs[clock_input]
                    .progress
                    .map(|p| grid_at_or_before(p, *interval_ns, *phase_ns)),
            };
            self.slots[id].target = target;
            if matches!(def.compute, ComputeMode::Tick) {
                self.slots[id].next = self.slots[id].target;
            }
            self.queue(id);
        }
    }
    fn queue(&mut self, id: usize) {
        if self.active[id] && !self.slots[id].queued {
            self.slots[id].queued = true;
            self.ready.push_back(id);
        }
    }
    fn epochs(&self, id: usize) -> Vec<(InputKey, u64)> {
        self.plan.definitions[id]
            .inputs
            .iter()
            .map(|i| (i.key.clone(), self.store.inputs[&i.key].epoch))
            .collect()
    }
    fn set_status(&mut self, id: usize, status: FactorStatus, reason: &str) {
        let d = &self.plan.definitions[id];
        let old = self.cache.get_latest(&d.id);
        if old.as_ref().is_some_and(|r| {
            status != FactorStatus::Rebuilding
                && r.status == status
                && r.reason.as_deref() == Some(reason)
                && r.source_epoch == self.epochs(id)
        }) {
            return;
        }
        let result = FactorResult {
            factor_id: d.id.clone(),
            definition_version: d.version.clone(),
            run_id: self.run_id.clone(),
            value: None,
            as_of: old.as_ref().and_then(|r| r.as_of),
            computed_at: old.as_ref().and_then(|r| r.computed_at),
            revision: old.as_ref().map_or(1, |r| r.revision + 1),
            source_epoch: self.epochs(id),
            status,
            reason: Some(reason.into()),
            reason_code: Some(match status {
                FactorStatus::WarmingUp => FactorReason::Warmup,
                FactorStatus::Rebuilding => FactorReason::Repairing,
                FactorStatus::Stale => FactorReason::SourceStale,
                _ => FactorReason::SourceBlocked,
            }),
        };
        self.cache.commit(id, result, false);
    }
    /// 一个单位只消费一条记录或计算一个网格点，预算用尽后保留游标。
    pub fn advance(&mut self, now_ns: i64, budget: usize) -> usize {
        self.refresh_demand();
        let mut work = 0;
        while work < budget {
            let Some(id) = self.ready.pop_front() else {
                break;
            };
            self.slots[id].queued = false;
            match self.step(id, now_ns) {
                Ok(more) => {
                    if more {
                        self.queue(id);
                    }
                }
                Err(e) => {
                    self.slots[id].metrics.errors += 1;
                    self.slots[id].factor.reset();
                    self.slots[id].checkpoints.clear();
                    self.set_status(id, FactorStatus::Invalid, &e.0);
                    let mut result = (*self
                        .cache
                        .get_latest(&self.plan.definitions[id].id)
                        .unwrap())
                    .clone();
                    result.reason_code = Some(FactorReason::ComputationError);
                    self.cache.commit(id, result, false);
                }
            }
            work += 1;
        }
        work
    }
    fn step(&mut self, id: usize, now_ns: i64) -> Result<bool> {
        let d = &self.plan.definitions[id];
        if let Some(reason) = d
            .inputs
            .iter()
            .find_map(|i| self.store.inputs[&i.key].blocked.clone())
        {
            self.set_status(id, FactorStatus::Invalid, &reason);
            return Ok(false);
        }
        let Some(target) = self.slots[id].target else {
            return Ok(false);
        };
        let interval = match d.compute {
            ComputeMode::Tick => None,
            ComputeMode::Interval {
                interval_ns,
                phase_ns,
                ..
            } => Some((interval_ns, phase_ns)),
        };
        if self.slots[id].dirty.is_some()
            && interval.is_some_and(|(step, _)| {
                self.slots[id]
                    .last
                    .is_some_and(|last| target < last.saturating_add(step))
            })
        {
            return Ok(false);
        }
        if let Some(from) = self.slots[id].dirty.take() {
            let begin = Instant::now();
            let epochs = self.epochs(id);
            let s = &mut self.slots[id];
            s.metrics.repairs += 1;
            match s.factor.repair(from, self.store.view(target))? {
                Repair::Recompute => {
                    s.cursors.clear();
                    s.next = Some(
                        interval
                            .and_then(|(step, _)| s.last.map(|last| last.saturating_add(step)))
                            .unwrap_or(target),
                    );
                }
                Repair::Replay => {
                    s.replay_until = s.last;
                    while s.checkpoints.back().is_some_and(|cp| {
                        cp.at >= from
                            || cp.epochs != epochs
                            || d.inputs.iter().any(|i| {
                                self.store.inputs[&i.key]
                                    .records
                                    .front()
                                    .is_none_or(|r| r.source_time_ns > cp.at)
                            })
                    }) {
                        s.checkpoints.pop_back();
                    }
                    if let Some(cp) = s.checkpoints.back() {
                        s.factor.restore(&cp.state)?;
                        s.cursors = cp.cursors.clone();
                        s.next = Some(cp.at.saturating_add(interval.map_or(1, |v| v.0)));
                    } else {
                        s.factor.reset();
                        s.cursors.clear();
                        s.next = None;
                        s.warmup_start = None;
                    }
                }
                Repair::Rewarm => {
                    s.factor.reset();
                    s.cursors.clear();
                    s.checkpoints.clear();
                    s.next = None;
                    s.replay_until = s.last;
                    s.warmup_start = None;
                }
            }
            s.metrics.repair_ns += begin.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        }
        let start = d
            .inputs
            .iter()
            .filter_map(|i| {
                self.store.inputs[&i.key]
                    .records
                    .front()
                    .map(|r| r.source_time_ns)
            })
            .max();
        let Some(start) = start else {
            return Ok(false);
        };
        if self.slots[id].warmup_start.is_none() {
            self.slots[id].warmup_start = Some(start);
        }
        if self.slots[id].next.is_none() {
            self.slots[id].next =
                Some(interval.map_or(target, |(step, phase)| grid_at_or_after(start, step, phase)));
        }
        let at = self.slots[id].next.unwrap();
        if at > target {
            return Ok(false);
        }
        let view = self.store.view(at);
        let next = self.slots[id]
            .factor
            .consumes_inputs()
            .then(|| {
                d.inputs
                    .iter()
                    .filter_map(|i| {
                        let cursor = self.slots[id].cursors.get(&i.key);
                        let h = &self.store.inputs[&i.key];
                        let start = cursor.map_or(0, |p| {
                            h.records
                                .partition_point(|r| !compare_position(r, p).is_gt())
                        });
                        h.records
                            .get(start)
                            .filter(|r| r.source_time_ns <= at)
                            .map(|r| r.clone())
                    })
                    .min_by_key(|r| position(r))
            })
            .flatten();
        if let Some(record) = next {
            self.slots[id].factor.consume(&record, view)?;
            self.slots[id]
                .cursors
                .insert(record.key.clone(), position(&record));
            self.slots[id].metrics.consumed += 1;
            return Ok(true);
        }
        let stamp = self.stamp(id);
        let begin = Instant::now();
        let value = self.slots[id].factor.compute(view)?;
        self.slots[id].metrics.compute_ns +=
            begin.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.slots[id].metrics.calculations += 1;
        ensure(
            value.is_none_or(f64::is_finite),
            "factor returned non-finite value",
        )?;
        let complete=self.slots[id].warmup_start.is_some_and(|start|at.saturating_sub(start)>=d.warmup_ns) && d.inputs.iter().all(|i| {
            let h=&self.store.inputs[&i.key];
            h.complete_from.is_some_and(|start| at.saturating_sub(start)>=d.warmup_ns)
                && (i.key.kind==InputKind::Trade && matches!(&d.compute,ComputeMode::Interval{clock_input,..} if clock_input!=&i.key) || view.latest(&i.key).is_some_and(|r|at-r.source_time_ns<=d.max_age_ns))
        });
        let complete = complete
            && self.slots[id].factor.warmed_up(at)
            && (value.is_some()
                || d.inputs.iter().all(|i| {
                    let window = view.window(i);
                    window.complete
                        && (i.key.kind != InputKind::Bar
                            || window.records.windows(2).all(|p| {
                                p[1].source_time_ns - p[0].source_time_ns
                                    == i.key.period_ns.unwrap()
                            }))
                }));
        let repair_horizon = d.repair_horizon_ns;
        let replaying = self.slots[id].replay_until.is_some_and(|until| at < until);
        if !replaying {
            self.commit_result(id, &stamp, value, at, now_ns, complete)?;
            self.slots[id].replay_until = None;
        }
        let epochs = self.epochs(id);
        let s = &mut self.slots[id];
        if let Some(state) = s.factor.checkpoint() {
            s.checkpoints.push_back(Checkpoint {
                at,
                state,
                cursors: s.cursors.clone(),
                epochs,
            });
            let floor = at.saturating_sub(repair_horizon);
            while s.checkpoints.get(1).is_some_and(|cp| cp.at < floor) {
                s.checkpoints.pop_front();
            }
        }
        s.last = Some(s.last.unwrap_or(at).max(at));
        s.next = Some(interval.map_or(target.saturating_add(1), |(step, _)| {
            at.saturating_add(step)
        }));
        s.metrics.lag_ns = target.saturating_sub(at);
        Ok(s.next.is_some_and(|next| next <= target))
    }
    pub fn commit(
        &mut self,
        id: usize,
        stamp: &InputStamp,
        value: Option<f64>,
        at: i64,
        now: i64,
    ) -> Result<()> {
        self.commit_result(id, stamp, value, at, now, true)
    }
    fn commit_result(
        &mut self,
        id: usize,
        stamp: &InputStamp,
        value: Option<f64>,
        at: i64,
        now: i64,
        complete: bool,
    ) -> Result<()> {
        ensure(
            *stamp == self.stamp(id),
            "input version changed before result commit",
        )?;
        ensure(
            self.plan.definitions[id]
                .inputs
                .iter()
                .all(|i| self.store.inputs[&i.key].blocked.is_none()),
            "cannot commit invalid source epoch",
        )?;
        ensure(value.is_none_or(f64::is_finite), "non-finite result")?;
        let d = &self.plan.definitions[id];
        let old = self.cache.get_latest(&d.id);
        let r = FactorResult {
            factor_id: d.id.clone(),
            definition_version: d.version.clone(),
            run_id: self.run_id.clone(),
            value: value.filter(|_| complete),
            as_of: Some(at),
            computed_at: Some(now),
            revision: old.map_or(1, |r| r.revision + 1),
            source_epoch: self.epochs(id),
            status: if !complete {
                FactorStatus::WarmingUp
            } else if value.is_some() {
                FactorStatus::Ready
            } else {
                FactorStatus::Missing
            },
            reason: if complete && value.is_some() {
                None
            } else if complete {
                Some("formula has no numerical value".into())
            } else {
                Some("input window or factor warmup incomplete".into())
            },
            reason_code: if !complete {
                Some(FactorReason::Warmup)
            } else if value.is_none() {
                Some(FactorReason::UndefinedValue)
            } else {
                None
            },
        };
        self.cache.commit(id, r, true);
        Ok(())
    }
    pub fn expire(&mut self, now_ns: i64) {
        self.refresh_demand();
        for id in 0..self.slots.len() {
            if !self.active[id] {
                continue;
            }
            let d = &self.plan.definitions[id];
            let expired=d.inputs.iter().filter(|i|i.key.kind!=InputKind::Trade || !matches!(&d.compute,ComputeMode::Interval{clock_input,..} if clock_input!=&i.key)).any(|i|self.store.inputs[&i.key].records.back().is_none_or(|r|now_ns.saturating_sub(r.received_ns())>d.max_age_ns));
            if expired
                && self.cache.get_latest(&d.id).is_some_and(|r| {
                    matches!(r.status, FactorStatus::Ready | FactorStatus::Missing)
                })
            {
                self.set_status(id, FactorStatus::Stale, "source receive age exceeded");
            }
        }
    }
}
