use crate::{engine::CacheHandle, store::grid_at_or_after, *};
use pm_contracts::Validate;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct GroupKey {
    pub factor_id: String,
    pub interval_ns: i64,
    pub phase_ns: i64,
}
impl GroupKey {
    pub fn topic(&self) -> String {
        let id: String = self.factor_id.bytes().map(|b| format!("{b:02x}")).collect();
        format!("factors.{id}.{}.{}", self.interval_ns, self.phase_ns)
    }
}
struct Group {
    consumers: Vec<String>,
    next: i64,
}
#[derive(Clone, Debug)]
pub struct Delivery {
    pub group: GroupKey,
    pub consumers: Vec<String>,
    pub published_at: i64,
    pub result: Arc<FactorResult>,
}
pub struct PublishEngine {
    groups: BTreeMap<GroupKey, Group>,
    pub deliveries: u64,
    pub cache_reads: u64,
}
impl PublishEngine {
    pub fn new(
        subscriptions: Vec<FactorSubscription>,
        known: &BTreeSet<String>,
        start_ns: i64,
    ) -> Result<Self> {
        let mut groups: BTreeMap<GroupKey, Group> = BTreeMap::new();
        let mut identities = BTreeSet::new();
        for s in subscriptions {
            s.validate()?;
            ensure(
                known.contains(&s.factor_id),
                "subscription refers to unknown factor",
            )?;
            let key = GroupKey {
                factor_id: s.factor_id,
                interval_ns: s.publish_interval_ns,
                phase_ns: s.phase_ns,
            };
            ensure(
                identities.insert((key.clone(), s.consumer_id.clone())),
                "duplicate subscription",
            )?;
            groups
                .entry(key)
                .or_insert_with(|| Group {
                    consumers: vec![],
                    next: grid_at_or_after(start_ns, s.publish_interval_ns, s.phase_ns),
                })
                .consumers
                .push(s.consumer_id);
        }
        Ok(Self {
            groups,
            deliveries: 0,
            cache_reads: 0,
        })
    }
    pub fn poll(&mut self, now_ns: i64, cache: &CacheHandle) -> Vec<Delivery> {
        let mut out = vec![];
        for (key, g) in &mut self.groups {
            if now_ns < g.next {
                continue;
            }
            self.cache_reads += 1;
            if let Some(result) = cache.get_latest(&key.factor_id) {
                out.push(Delivery {
                    group: key.clone(),
                    consumers: g.consumers.clone(),
                    published_at: now_ns,
                    result,
                });
                self.deliveries += 1;
            }
            g.next = grid_at_or_after(now_ns.saturating_add(1), key.interval_ns, key.phase_ns);
        }
        out
    }
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }
}
