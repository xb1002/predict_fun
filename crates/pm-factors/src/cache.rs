use crate::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, RwLock},
};

#[derive(Clone, Default)]
pub struct CacheHandle(Arc<RwLock<Cache>>);

/// 启动时绑定的只读列选择；运行身份防止跨实例复用下标。
pub struct FactorSelection {
    run_id: String,
    ids: Vec<String>,
    indices: Vec<Option<usize>>,
}

pub struct CacheHealth {
    pub states: BTreeMap<&'static str, usize>,
    pub groups: Vec<GroupHealth>,
    pub issues: Vec<Arc<FactorResult>>,
}
pub struct GroupHealth {
    pub id: String,
    pub members: usize,
    pub status: FactorStatus,
    pub as_of: Option<i64>,
    pub pending_frames: usize,
    pub skipped_frames: u64,
}

#[derive(Default)]
struct Cache {
    run_id: String,
    observation: u64,
    indices: BTreeMap<String, usize>,
    results: Vec<Option<Arc<FactorResult>>>,
    groups: Vec<Group>,
    pinned: Vec<bool>,
    active: Vec<bool>,
    demand_generation: u64,
}

struct Group {
    definition: FactorReadGroup,
    members: Vec<usize>,
    token: FactorInputToken,
    statuses: Vec<FactorStatus>,
    pending: BTreeMap<i64, Vec<Option<Arc<FactorResult>>>>,
    latest: Option<Arc<FactorFrame>>,
    discarded_through: Option<i64>,
    skipped: u64,
    demands: Option<BTreeMap<String, Vec<usize>>>,
}

impl Group {
    fn status(&self) -> FactorStatus {
        [
            FactorStatus::Invalid,
            FactorStatus::Rebuilding,
            FactorStatus::Stale,
            FactorStatus::WarmingUp,
            FactorStatus::Missing,
            FactorStatus::Ready,
        ]
        .into_iter()
        .find(|s| self.statuses.contains(s))
        .unwrap_or(FactorStatus::WarmingUp)
    }

    fn invalidate(&mut self, member: usize) {
        self.token.input_generation += 1;
        for slots in self.pending.values_mut() {
            slots[member] = None;
        }
        // 同点修复可复用未受影响成员；旧帧本身保持不可变。
        if let Some(frame) = &self.latest {
            if self.discarded_through.is_none_or(|t| frame.as_of > t) {
                self.pending
                    .entry(frame.as_of)
                    .or_insert_with(|| frame.members.iter().cloned().map(Some).collect())[member] =
                    None;
            }
        }
        self.trim();
    }

    fn trim(&mut self) {
        while self.pending.len() > self.definition.pending_capacity {
            let (at, _) = self.pending.pop_first().unwrap();
            self.discarded_through = Some(self.discarded_through.unwrap_or(at).max(at));
            self.skipped += 1;
        }
    }

    fn complete(&mut self, member: usize, result: Arc<FactorResult>) {
        let Some(at) = result.as_of else { return };
        if self.discarded_through.is_some_and(|floor| at <= floor)
            || self.latest.as_ref().is_some_and(|f| at < f.as_of)
        {
            return;
        }
        let slots = self
            .pending
            .entry(at)
            .or_insert_with(|| vec![None; self.members.len()]);
        slots[member] = Some(result);
        self.trim();
        let Some(slots) = self.pending.get(&at) else {
            return;
        };
        if slots.iter().any(Option::is_none) {
            return;
        }
        let members: Vec<_> = slots.iter().map(|r| r.clone().unwrap()).collect();
        let mut epochs = BTreeMap::new();
        for result in &members {
            for (key, epoch) in &result.source_epoch {
                if epochs
                    .insert(key.clone(), *epoch)
                    .is_some_and(|old| old != *epoch)
                {
                    return;
                }
            }
        }
        let (frame_seq, revision) = self.latest.as_ref().map_or((1, 1), |f| {
            if f.as_of == at {
                (f.frame_seq, f.revision + 1)
            } else {
                (f.frame_seq + 1, 1)
            }
        });
        self.latest = Some(Arc::new(FactorFrame {
            token: self.token.clone(),
            frame_seq,
            as_of: at,
            revision,
            members,
            source_epoch: epochs.into_iter().collect(),
        }));
        self.pending.retain(|t, _| *t > at);
    }
}

impl CacheHandle {
    pub(crate) fn new(plan: &CompiledPlan, run_id: &str) -> Self {
        Self(Arc::new(RwLock::new(Cache {
            run_id: run_id.into(),
            indices: plan
                .definitions
                .iter()
                .enumerate()
                .map(|(i, d)| (d.id.clone(), i))
                .collect(),
            results: vec![None; plan.definitions.len()],
            groups: plan
                .read_groups
                .iter()
                .map(|g| Group {
                    definition: g.definition.clone(),
                    members: g.members.clone(),
                    token: FactorInputToken {
                        run_id: run_id.into(),
                        group_id: g.definition.id.clone(),
                        input_generation: 0,
                    },
                    statuses: vec![FactorStatus::WarmingUp; g.members.len()],
                    pending: BTreeMap::new(),
                    latest: None,
                    discarded_through: None,
                    skipped: 0,
                    demands: None,
                })
                .collect(),
            observation: 0,
            pinned: (0..plan.definitions.len())
                .map(|id| !plan.read_groups.iter().any(|g| g.members.contains(&id)))
                .collect(),
            active: vec![true; plan.definitions.len()],
            demand_generation: 0,
        })))
    }

    /// 有发布订阅的因子继续运行，不受模型读取需求影响。
    pub fn retain_active(&self, ids: &[String]) -> Result<()> {
        let mut cache = self.0.write().unwrap();
        let indices = ids
            .iter()
            .map(|id| {
                cache
                    .indices
                    .get(id)
                    .copied()
                    .ok_or_else(|| Error(format!("unknown retained factor: {id}")))
            })
            .collect::<Result<Vec<_>>>()?;
        for id in indices {
            cache.pinned[id] = true;
        }
        cache.refresh_active();
        Ok(())
    }

    /// 显式将读取组切换为按需模式；帧按声明顺序返回各消费者需求的并集。
    /// 空需求暂停该消费者；成员变化使旧 token 失效，不伪造未计算的成员。
    pub fn request_members(&self, group: &str, consumer: &str, ids: &[String]) -> Result<()> {
        ensure(!consumer.is_empty(), "factor demand requires a consumer")?;
        let mut cache = self.0.write().unwrap();
        let group_id = cache
            .groups
            .iter()
            .position(|g| g.definition.id == group)
            .ok_or_else(|| Error(format!("unknown demand group: {group}")))?;
        let mut selected = BTreeSet::new();
        for id in ids {
            let index = *cache
                .indices
                .get(id)
                .ok_or_else(|| Error(format!("unknown demanded factor: {id}")))?;
            ensure(
                cache.groups[group_id]
                    .definition
                    .members
                    .iter()
                    .any(|d| &d.id == id),
                "demanded factor is outside read group",
            )?;
            ensure(selected.insert(index), "duplicate demanded factor")?;
        }
        let indices = cache.indices.clone();
        let results = cache.results.clone();
        let g = &mut cache.groups[group_id];
        let demands = g.demands.get_or_insert_with(BTreeMap::new);
        let selected: Vec<_> = selected.into_iter().collect();
        if demands.get(consumer) == Some(&selected) {
            return Ok(());
        }
        demands.insert(consumer.into(), selected);
        let members: Vec<_> = g
            .definition
            .members
            .iter()
            .map(|d| indices[&d.id])
            .filter(|id| demands.values().any(|v| v.contains(id)))
            .collect();
        if members != g.members {
            g.members = members;
            g.statuses = vec![FactorStatus::WarmingUp; g.members.len()];
            g.token.input_generation += 1;
            g.pending.clear();
            g.latest = None;
            g.discarded_through = None;
            for member in 0..g.members.len() {
                let id = g.members[member];
                if let Some(result) = &results[id] {
                    g.statuses[member] = result.status;
                    if matches!(result.status, FactorStatus::Ready | FactorStatus::Missing) {
                        g.complete(member, result.clone());
                    }
                }
            }
        }
        cache.refresh_active();
        Ok(())
    }

    pub(crate) fn demand_since(&self, generation: u64) -> Option<(u64, Vec<bool>)> {
        let cache = self.0.read().unwrap();
        (cache.demand_generation != generation)
            .then(|| (cache.demand_generation, cache.active.clone()))
    }

    pub(crate) fn demand_changed(&self, generation: u64) -> bool {
        self.0.read().unwrap().demand_generation != generation
    }

    /// 健康信息只含状态与帧进度，完整数值仍通过读取接口获取。
    pub fn health(&self) -> CacheHealth {
        let cache = self.0.read().unwrap();
        let mut states = BTreeMap::new();
        for (id, result) in cache.results.iter().enumerate() {
            let state = if !cache.active[id] {
                "inactive"
            } else {
                match result.as_ref().map(|r| r.status) {
                    None => "pending",
                    Some(FactorStatus::Ready) => "ready",
                    Some(FactorStatus::Missing) => "missing",
                    Some(FactorStatus::Invalid) => "invalid",
                    Some(FactorStatus::Rebuilding) => "rebuilding",
                    Some(FactorStatus::Stale) => "stale",
                    Some(FactorStatus::WarmingUp) => "warming_up",
                }
            };
            *states.entry(state).or_default() += 1;
        }
        let groups = cache
            .groups
            .iter()
            .map(|g| GroupHealth {
                id: g.definition.id.clone(),
                members: g.members.len(),
                status: g.status(),
                as_of: g.latest.as_ref().map(|f| f.as_of),
                pending_frames: g.pending.len(),
                skipped_frames: g.skipped,
            })
            .collect();
        let issues = cache
            .results
            .iter()
            .enumerate()
            .filter(|(id, _)| cache.active[*id])
            .filter_map(|(_, r)| r.as_ref())
            .filter(|r| {
                matches!(
                    r.status,
                    FactorStatus::Invalid | FactorStatus::Rebuilding | FactorStatus::Stale
                )
            })
            .take(8)
            .cloned()
            .collect();
        CacheHealth {
            states,
            groups,
            issues,
        }
    }

    pub fn get_latest(&self, id: &str) -> Option<Arc<FactorResult>> {
        let cache = self.0.read().unwrap();
        cache
            .indices
            .get(id)
            .and_then(|i| cache.results[*i].clone())
    }

    pub fn bind(&self, ids: &[String]) -> FactorSelection {
        let cache = self.0.read().unwrap();
        FactorSelection {
            run_id: cache.run_id.clone(),
            ids: ids.to_vec(),
            indices: ids
                .iter()
                .map(|id| cache.indices.get(id).copied())
                .collect(),
        }
    }

    pub fn get_selected(&self, selection: &FactorSelection) -> FactorBatch {
        let cache = self.0.read().unwrap();
        let items = selection
            .ids
            .iter()
            .zip(&selection.indices)
            .map(|(id, index)| {
                let index = index.filter(|_| selection.run_id == cache.run_id);
                let result = index.and_then(|i| cache.results[i].clone());
                FactorRead {
                    factor_id: id.clone(),
                    lookup: if index.is_none() {
                        FactorLookup::Unknown
                    } else if result.is_none() {
                        FactorLookup::Pending
                    } else {
                        FactorLookup::Available
                    },
                    result,
                }
            })
            .collect();
        FactorBatch {
            run_id: cache.run_id.clone(),
            observation: cache.observation,
            items,
        }
    }

    pub fn get_many_latest(&self, ids: &[String]) -> FactorBatch {
        self.get_selected(&self.bind(ids))
    }

    pub fn read_frame(&self, id: &str) -> FactorFrameView {
        let cache = self.0.read().unwrap();
        let group = cache.groups.iter().find(|g| g.definition.id == id);
        FactorFrameView {
            lookup: match group {
                None => FactorLookup::Unknown,
                Some(g) if g.latest.is_none() => FactorLookup::Pending,
                _ => FactorLookup::Available,
            },
            token: group.map(|g| g.token.clone()),
            frame: group.and_then(|g| g.latest.clone()),
            status: group.map(Group::status),
            pending_frames: group.map_or(0, |g| g.pending.len()),
            skipped_frames: group.map_or(0, |g| g.skipped),
        }
    }

    pub fn is_current(&self, token: &FactorInputToken) -> bool {
        let cache = self.0.read().unwrap();
        cache.run_id == token.run_id
            && cache.groups.iter().any(|g| {
                &g.token == token
                    && matches!(g.status(), FactorStatus::Ready | FactorStatus::Missing)
            })
    }

    pub(crate) fn commit(&self, id: usize, result: FactorResult, completed: bool) {
        let result = Arc::new(result);
        let mut cache = self.0.write().unwrap();
        cache.observation += 1;
        cache.results[id] = Some(result.clone());
        for group in &mut cache.groups {
            if let Some(member) = group.members.iter().position(|i| *i == id) {
                if !completed
                    || (group.statuses[member] != result.status
                        && !matches!(result.status, FactorStatus::Ready | FactorStatus::Missing))
                {
                    group.invalidate(member);
                }
                group.statuses[member] = result.status;
                if completed {
                    group.complete(member, result.clone());
                }
            }
        }
    }
}

impl Cache {
    fn refresh_active(&mut self) {
        let mut active = self.pinned.clone();
        for group in &self.groups {
            for id in &group.members {
                active[*id] = true;
            }
        }
        if active != self.active {
            self.active = active;
            self.demand_generation += 1;
        }
    }
}
