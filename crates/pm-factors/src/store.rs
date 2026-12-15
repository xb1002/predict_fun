use crate::*;
use pm_contracts::Validate;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

pub type Position = (i64, u64, String);
pub fn position(r: &FactorRecord) -> Position {
    (r.source_time_ns, r.sequence.unwrap_or(0), r.id().into())
}
pub fn compare_position(r: &FactorRecord, p: &Position) -> std::cmp::Ordering {
    (r.source_time_ns, r.sequence.unwrap_or(0), r.id()).cmp(&(p.0, p.1, p.2.as_str()))
}
fn same(a: &FactorRecord, b: &FactorRecord) -> bool {
    let mut a = a.clone();
    let mut b = b.clone();
    a.epoch = 0;
    b.epoch = 0;
    match (&mut a.event, &mut b.event) {
        (pm_contracts::CanonicalEvent::Trade(a), pm_contracts::CanonicalEvent::Trade(b)) => {
            a.envelope.ts_init_ns = 0;
            b.envelope.ts_init_ns = 0;
            a.envelope.ingest_track = None;
            b.envelope.ingest_track = None;
        }
        (pm_contracts::CanonicalEvent::Bar(a), pm_contracts::CanonicalEvent::Bar(b)) => {
            // 同一闭合柱可由 REST 和实时轨道交付，传输元数据不属于柱内容。
            a.envelope.ts_init_ns = 0;
            b.envelope.ts_init_ns = 0;
            a.envelope.ingest_track = None;
            b.envelope.ingest_track = None;
            a.envelope.stream.clear();
            b.envelope.stream.clear();
        }
        _ => {}
    }
    a == b
}
#[derive(Clone, Debug)]
pub struct Change {
    pub key: InputKey,
    pub from_ns: i64,
    pub revised: bool,
    pub lost: bool,
}
#[derive(Clone, Debug)]
pub struct Sample {
    pub as_of: i64,
    pub record: Option<Arc<FactorRecord>>,
}
#[derive(Default)]
pub struct History {
    pub records: VecDeque<Arc<FactorRecord>>,
    pub epoch: u64,
    pub revision: u64,
    pub progress: Option<i64>,
    pub complete_from: Option<i64>,
    pub blocked: Option<String>,
    pub duplicates: u64,
    pub late: u64,
    pub outside: u64,
    identities: BTreeMap<String, Arc<FactorRecord>>,
    identity_order: BTreeMap<Position, String>,
    samples: BTreeMap<Sampling, VecDeque<Sample>>,
}
pub struct SharedDataStore {
    pub inputs: BTreeMap<InputKey, History>,
    retention: BTreeMap<InputKey, Retention>,
    capacity: usize,
}
impl SharedDataStore {
    pub fn new(plan: &CompiledPlan, capacity: usize) -> Result<Self> {
        ensure(capacity > 1, "history capacity must exceed one")?;
        ensure(
            plan.retention.values().all(|r| r.rows < capacity),
            "declared rows plus seed exceed capacity",
        )?;
        let mut inputs: BTreeMap<_, _> = plan
            .retention
            .keys()
            .cloned()
            .map(|k| (k, History::default()))
            .collect();
        for d in &plan.definitions {
            for i in &d.inputs {
                if let Some(s) = &i.sampling {
                    inputs
                        .get_mut(&i.key)
                        .unwrap()
                        .samples
                        .entry(s.clone())
                        .or_default();
                }
            }
        }
        Ok(Self {
            inputs,
            retention: plan.retention.clone(),
            capacity,
        })
    }
    pub fn view(&self, as_of: i64) -> DataView<'_> {
        DataView { store: self, as_of }
    }
    pub fn apply(&mut self, input: &FactorInput) -> Result<Vec<Change>> {
        input.validate()?;
        let mut changes = BTreeMap::<InputKey, Change>::new();
        match input {
            FactorInput::Append(records) => {
                // 冲突先验证，禁止只应用半批。
                for r in records {
                    let h = self
                        .inputs
                        .get(&r.key)
                        .ok_or_else(|| Error("unregistered input".into()))?;
                    if r.epoch < h.epoch {
                        continue;
                    }
                    if let Some(old) = h.identities.get(r.id()) {
                        ensure(same(old, r), "conflicting input identity")?;
                    }
                    for other in records.iter().take_while(|other| !std::ptr::eq(*other, r)) {
                        if other.key == r.key && other.id() == r.id() {
                            ensure(same(other, r), "conflicting identity inside batch")?;
                        }
                    }
                }
                for r in records {
                    let h = self.inputs.get_mut(&r.key).unwrap();
                    if r.epoch < h.epoch {
                        continue;
                    }
                    if r.epoch > h.epoch && h.progress.is_some() {
                        h.blocked = Some("source epoch changed; explicit recovery required".into());
                        h.records.clear();
                        if r.key.kind != InputKind::Trade {
                            h.identities.clear();
                            h.identity_order.clear();
                        }
                        h.complete_from = None;
                    }
                    h.epoch = r.epoch;
                    if h.identities.contains_key(r.id()) {
                        h.duplicates += 1;
                        continue;
                    }
                    let order = position(r);
                    let late = h
                        .records
                        .back()
                        .is_some_and(|last| compare_position(last, &order).is_gt());
                    if matches!(r.key.kind, InputKind::Bbo | InputKind::Book) && late {
                        continue;
                    }
                    if h.records
                        .front()
                        .is_some_and(|first| r.source_time_ns < first.source_time_ns)
                        && h.complete_from
                            .is_some_and(|start| r.source_time_ns < start)
                    {
                        h.outside += 1;
                        changes.insert(
                            r.key.clone(),
                            Change {
                                key: r.key.clone(),
                                from_ns: r.source_time_ns,
                                revised: true,
                                lost: false,
                            },
                        );
                        continue;
                    }
                    h.complete_from.get_or_insert(r.source_time_ns);
                    h.progress = Some(h.progress.unwrap_or(r.source_time_ns).max(r.source_time_ns));
                    let row = Arc::new(r.clone());
                    h.identities.insert(r.id().into(), row.clone());
                    h.identity_order.insert(order.clone(), r.id().into());
                    if late {
                        let at = h
                            .records
                            .partition_point(|v| compare_position(v, &order).is_lt());
                        h.records.insert(at, row);
                        h.late += 1;
                    } else {
                        h.records.push_back(row);
                    }
                    h.revision += 1;
                    changes
                        .entry(r.key.clone())
                        .and_modify(|c| {
                            c.from_ns = c.from_ns.min(r.source_time_ns);
                            c.revised |= late;
                        })
                        .or_insert(Change {
                            key: r.key.clone(),
                            from_ns: r.source_time_ns,
                            revised: late,
                            lost: false,
                        });
                }
            }
            FactorInput::ReplaceRange {
                key,
                from_ns,
                records,
                epoch,
            } => {
                let h = self
                    .inputs
                    .get_mut(key)
                    .ok_or_else(|| Error("unregistered replacement".into()))?;
                if *epoch < h.epoch {
                    return Ok(vec![]);
                }
                ensure(*epoch == h.epoch, "replacement cannot change source epoch")?;
                ensure(
                    records
                        .windows(2)
                        .all(|w| position(&w[0]) < position(&w[1])),
                    "replacement is not strictly ordered",
                )?;
                let ids: std::collections::BTreeSet<_> = records.iter().map(|r| r.id()).collect();
                ensure(
                    ids.len() == records.len()
                        && h.records
                            .iter()
                            .filter(|r| r.source_time_ns < *from_ns)
                            .all(|r| !ids.contains(r.id())),
                    "replacement duplicates an input identity",
                )?;
                ensure(
                    records.iter().all(|r| {
                        !matches!(r.event, pm_contracts::CanonicalEvent::OrderBookDelta(_))
                    }),
                    "book owner must submit materialized bounded depth views",
                )?;
                h.records.retain(|r| r.source_time_ns < *from_ns);
                h.records.extend(records.iter().cloned().map(Arc::new));
                h.identities = h
                    .records
                    .iter()
                    .map(|r| (r.id().into(), r.clone()))
                    .collect();
                h.identity_order = h
                    .records
                    .iter()
                    .map(|r| (position(r), r.id().into()))
                    .collect();
                h.progress = h
                    .records
                    .back()
                    .map(|r| r.source_time_ns.max(h.progress.unwrap_or(r.source_time_ns)))
                    .or(h.progress);
                h.revision += 1;
                h.blocked = None;
                changes.insert(
                    key.clone(),
                    Change {
                        key: key.clone(),
                        from_ns: *from_ns,
                        revised: true,
                        lost: false,
                    },
                );
            }
            FactorInput::ContinuityLost { key, epoch, reason } => {
                let h = self
                    .inputs
                    .get_mut(key)
                    .ok_or_else(|| Error("unregistered continuity input".into()))?;
                if *epoch < h.epoch {
                    return Ok(vec![]);
                }
                h.epoch = *epoch;
                h.blocked = Some(reason.clone());
                h.revision += 1;
                changes.insert(
                    key.clone(),
                    Change {
                        key: key.clone(),
                        from_ns: h.progress.unwrap_or(1),
                        revised: true,
                        lost: true,
                    },
                );
            }
            FactorInput::Recovered {
                key,
                epoch,
                complete_from_ns,
            } => {
                let h = self
                    .inputs
                    .get_mut(key)
                    .ok_or_else(|| Error("unregistered recovery input".into()))?;
                if *epoch < h.epoch {
                    return Ok(vec![]);
                }
                h.epoch = *epoch;
                h.blocked = None;
                h.records.clear();
                if key.kind != InputKind::Trade {
                    h.identities.clear();
                    h.identity_order.clear();
                }
                h.progress = None;
                h.complete_from = Some(*complete_from_ns);
                h.revision += 1;
                for samples in h.samples.values_mut() {
                    samples.clear();
                }
                changes.insert(
                    key.clone(),
                    Change {
                        key: key.clone(),
                        from_ns: *complete_from_ns,
                        revised: true,
                        lost: true,
                    },
                );
            }
        }
        for change in changes.values() {
            let h = self.inputs.get_mut(&change.key).unwrap();
            trim(h, &self.retention[&change.key], self.capacity);
            sample(h, change.from_ns, self.capacity);
        }
        Ok(changes.into_values().collect())
    }
}
fn trim(h: &mut History, r: &Retention, capacity: usize) {
    let floor = h.progress.unwrap_or(0).saturating_sub(r.duration_ns);
    while h.records.len() > r.rows.max(1) + 1
        && h.records.get(1).is_some_and(|v| v.source_time_ns < floor)
    {
        let old = h.records.pop_front().unwrap();
        h.identities.remove(old.id());
        h.identity_order.remove(&position(&old));
        h.complete_from = Some(
            h.complete_from
                .unwrap_or(old.source_time_ns)
                .max(old.source_time_ns),
        );
    }
    let identity_floor = h
        .records
        .front()
        .map_or(floor, |v| v.source_time_ns.min(floor));
    while h
        .identity_order
        .first_key_value()
        .is_some_and(|(p, _)| p.0 < identity_floor)
    {
        let (_, id) = h.identity_order.pop_first().unwrap();
        h.identities.remove(&id);
    }
    if h.identities.len() > capacity {
        h.blocked = Some("identity repair coverage exceeds capacity".into());
    }
    if h.records.len() > capacity {
        h.blocked = Some("history capacity cannot satisfy declared retention".into());
        while h.records.len() > capacity {
            let old = h.records.pop_front().unwrap();
            h.identities.remove(old.id());
            h.identity_order.remove(&position(&old));
        }
        h.complete_from = h.records.front().map(|r| r.source_time_ns);
    }
}
pub fn grid_at_or_before(t: i64, interval: i64, phase: i64) -> i64 {
    t - (t - phase).rem_euclid(interval)
}
pub fn grid_at_or_after(t: i64, interval: i64, phase: i64) -> i64 {
    let before = grid_at_or_before(t, interval, phase);
    if before == t {
        t
    } else {
        before.saturating_add(interval)
    }
}
fn sample(h: &mut History, from: i64, capacity: usize) {
    let Some(progress) = h.progress else {
        return;
    };
    let Some(first) = h.records.front() else {
        return;
    };
    for (spec, samples) in &mut h.samples {
        while samples.back().is_some_and(|s| s.as_of >= from) {
            samples.pop_back();
        }
        while samples
            .front()
            .is_some_and(|s| s.as_of < first.source_time_ns)
        {
            samples.pop_front();
        }
        let mut next = samples.back().map_or_else(
            || grid_at_or_after(first.source_time_ns, spec.interval_ns, spec.phase_ns),
            |s| s.as_of.saturating_add(spec.interval_ns),
        );
        if (progress - next) / spec.interval_ns >= capacity as i64 {
            h.blocked = Some("sampling backlog exceeds history capacity".into());
            continue;
        }
        while next <= progress {
            let record = h
                .records
                .iter()
                .rev()
                .find(|r| r.source_time_ns <= next && next - r.source_time_ns <= spec.max_age_ns)
                .cloned();
            samples.push_back(Sample {
                as_of: next,
                record,
            });
            if samples.len() > capacity {
                samples.pop_front();
            }
            let Some(n) = next.checked_add(spec.interval_ns) else {
                break;
            };
            next = n;
        }
    }
}
#[derive(Clone, Copy)]
pub struct DataView<'a> {
    store: &'a SharedDataStore,
    pub as_of: i64,
}
pub struct WindowView<'a> {
    pub records: Vec<&'a FactorRecord>,
    pub complete: bool,
    pub revision: u64,
    pub epoch: u64,
    pub reason: Option<&'a str>,
}
impl<'a> DataView<'a> {
    pub fn input_identity(&self, key: &InputKey) -> Option<(u64, u64)> {
        self.history(key).map(|h| (h.epoch, h.revision))
    }
    fn history(&self, key: &InputKey) -> Option<&'a History> {
        self.store.inputs.get(key)
    }
    pub fn latest(&self, key: &InputKey) -> Option<&'a FactorRecord> {
        self.history(key)?
            .records
            .iter()
            .rev()
            .find(|r| r.source_time_ns <= self.as_of)
            .map(AsRef::as_ref)
    }
    pub fn is_complete(&self, requirement: &InputRequirement) -> bool {
        if requirement.sampling.is_some() {
            return self.window(requirement).complete;
        }
        let Some(h) = self.history(&requirement.key) else {
            return false;
        };
        if h.blocked.is_some() {
            return false;
        }
        let end = h
            .records
            .partition_point(|r| r.source_time_ns <= self.as_of);
        match requirement.window {
            Window::Latest => end > 0,
            Window::Rows(n) => end >= n,
            Window::Time(ns) => h
                .complete_from
                .is_some_and(|from| from <= self.as_of.saturating_sub(ns)),
        }
    }
    pub fn window(&self, requirement: &InputRequirement) -> WindowView<'a> {
        let Some(h) = self.history(&requirement.key) else {
            return WindowView {
                records: vec![],
                complete: false,
                revision: 0,
                epoch: 0,
                reason: Some("unknown input"),
            };
        };
        let mut complete = h.blocked.is_none();
        let records: Vec<_>;
        if let Some(spec) = &requirement.sampling {
            let samples: Vec<_> = h.samples[spec]
                .iter()
                .filter(|s| s.as_of <= self.as_of)
                .collect();
            let selected: Vec<_> = match requirement.window {
                Window::Time(ns) => samples
                    .into_iter()
                    .filter(|s| s.as_of > self.as_of.saturating_sub(ns))
                    .collect(),
                Window::Rows(n) => samples
                    .into_iter()
                    .rev()
                    .take(n)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect(),
                Window::Latest => vec![],
            };
            complete &= selected.iter().all(|s| s.record.is_some());
            records = selected
                .into_iter()
                .filter_map(|s| s.record.as_deref())
                .collect();
        } else {
            let end = h
                .records
                .partition_point(|r| r.source_time_ns <= self.as_of);
            let start = match requirement.window {
                Window::Latest => end.saturating_sub(1),
                Window::Rows(n) => end.saturating_sub(n),
                Window::Time(ns) => h
                    .records
                    .partition_point(|r| r.source_time_ns <= self.as_of.saturating_sub(ns)),
            };
            records = h.records.range(start..end).map(AsRef::as_ref).collect();
        }
        complete &= match requirement.window {
            Window::Latest => !records.is_empty(),
            Window::Rows(n) => records.len() == n,
            Window::Time(ns) => h
                .complete_from
                .is_some_and(|t| t <= self.as_of.saturating_sub(ns)),
        };
        WindowView {
            records,
            complete,
            revision: h.revision,
            epoch: h.epoch,
            reason: h.blocked.as_deref(),
        }
    }
}
