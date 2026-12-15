use anyhow::{Result, ensure};
use pm_contracts::factors::*;
use pm_factors::{
    CompiledPlan, InputCapability, builtin,
    engine::{CacheHandle, FactorEngine},
    publish::{Delivery, GroupKey, PublishEngine},
};
use pm_market_data::{
    factor_feed::{FactorFeed, FactorReceiver},
    factor_sources::FactorSourcePlan,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct FactorConfig {
    pub definitions: Vec<FactorDefinition>,
    pub read_groups: Vec<pm_contracts::factors::FactorReadGroup>,
    pub subscriptions: Vec<FactorSubscription>,
    pub input_capacity: usize,
    pub history_capacity: usize,
    pub budget_us: u64,
}
impl Default for FactorConfig {
    fn default() -> Self {
        Self {
            definitions: vec![],
            read_groups: vec![],
            subscriptions: vec![],
            input_capacity: 8192,
            history_capacity: 100_000,
            budget_us: 64,
        }
    }
}
impl FactorConfig {
    pub fn compile(&self) -> Result<CompiledPlan> {
        ensure!(
            self.input_capacity >= 16 && self.history_capacity >= 2 && self.budget_us > 0,
            "invalid factor capacities or work budget"
        );
        let keys = self
            .definitions
            .iter()
            .flat_map(|d| d.inputs.iter())
            .map(|i| i.key.clone());
        let source = FactorSourcePlan::new(keys)?;
        let caps = source
            .inputs
            .iter()
            .map(|key| {
                (
                    key.clone(),
                    InputCapability {
                        server_time: true,
                        sizes: matches!(key.kind, InputKind::Book | InputKind::Bbo),
                        depth: if matches!(key.kind, InputKind::Book | InputKind::Bbo) {
                            5000
                        } else {
                            0
                        },
                    },
                )
            })
            .collect();
        let plan = CompiledPlan::compile(self.definitions.clone(), &caps)?
            .with_read_groups(self.read_groups.clone())?;
        builtin::implementations(&plan)?;
        PublishEngine::new(
            self.subscriptions.clone(),
            &plan.definitions.iter().map(|d| d.id.clone()).collect(),
            0,
        )?;
        Ok(plan)
    }
    pub fn sources(&self) -> Result<FactorSourcePlan> {
        let p = self.compile()?;
        Ok(FactorSourcePlan::new(p.retention.keys().cloned())?)
    }
}
#[derive(Clone, Default)]
pub struct FactorHandle {
    pub cache: CacheHandle,
    pub diagnostics: Arc<RwLock<serde_json::Value>>,
    groups: Arc<RwLock<BTreeMap<GroupKey, Delivery>>>,
}
impl FactorHandle {
    pub fn latest_delivery(&self, key: &GroupKey) -> Option<Delivery> {
        self.groups.read().unwrap().get(key).cloned()
    }
}
pub struct FactorHost {
    pub engine: FactorEngine,
    pub receiver: FactorReceiver,
    publisher: PublishEngine,
    handle: FactorHandle,
    budget: Duration,
    last_diagnostic: Instant,
}
#[derive(Default, Serialize)]
struct ComputeTotals {
    consumed: u64,
    calculations: u64,
    repairs: u64,
    errors: u64,
    compute_ns: u64,
    repair_ns: u64,
}
impl FactorHost {
    pub fn new(config: &FactorConfig, feed: &FactorFeed) -> Result<Self> {
        let plan = config.compile()?;
        let implementations = builtin::implementations(&plan)?;
        let mut engine = FactorEngine::new(
            plan,
            implementations,
            config.history_capacity,
            format!("{}:{}", std::process::id(), pm_market_data::time::now_ns()),
        )?;
        let publisher = PublishEngine::new(
            config.subscriptions.clone(),
            &config.definitions.iter().map(|d| d.id.clone()).collect(),
            pm_market_data::time::now_ns(),
        )?;
        let handle = FactorHandle {
            cache: engine.cache(),
            ..Default::default()
        };
        handle.cache.retain_active(
            &config
                .subscriptions
                .iter()
                .map(|s| s.factor_id.clone())
                .collect::<Vec<_>>(),
        )?;
        let receiver = feed.subscribe(config.input_capacity)?;
        for (key, h) in &mut engine.store.inputs {
            h.blocked = Some("awaiting requested source baseline".into());
            receiver.request_recovery(key);
        }
        Ok(Self {
            engine,
            receiver,
            publisher,
            handle,
            budget: Duration::from_micros(config.budget_us),
            last_diagnostic: Instant::now() - Duration::from_secs(1),
        })
    }
    pub fn handle(&self) -> FactorHandle {
        self.handle.clone()
    }
    pub fn pending(&self) -> bool {
        self.engine.pending() || self.receiver.has_pending()
    }
    pub fn pump(&mut self, now: i64) -> Vec<Delivery> {
        let started = Instant::now();
        let mut inputs = 0;
        for _ in 0..4 {
            let Some(control) = self.receiver.try_control() else {
                break;
            };
            let _ = self.engine.ingest(&control);
        }
        while started.elapsed() < self.budget {
            if self.engine.pending() {
                self.engine.advance(now, 1);
                continue;
            }
            if inputs >= 4 {
                break;
            }
            let Some(input) = self.receiver.try_next() else {
                break;
            };
            inputs += 1;
            if let Err(error) = self.engine.ingest(&input) {
                tracing::warn!(%error,"factor input rejected");
                let keys: Vec<_> = match input.as_ref() {
                    FactorInput::Append(rs) => rs.iter().map(|r| r.key.clone()).collect(),
                    FactorInput::ReplaceRange { key, .. }
                    | FactorInput::ContinuityLost { key, .. }
                    | FactorInput::Recovered { key, .. } => vec![key.clone()],
                };
                for key in keys {
                    self.receiver.request_recovery(&key);
                }
            }
        }
        self.engine.expire(now);
        let deliveries = if self.publisher.group_count() == 0 {
            Vec::new()
        } else {
            self.publisher.poll(now, &self.handle.cache)
        };
        for d in &deliveries {
            self.handle
                .groups
                .write()
                .unwrap()
                .insert(d.group.clone(), d.clone());
        }
        if self.last_diagnostic.elapsed() >= Duration::from_secs(1) {
            let metrics = self.engine.metrics();
            let mut totals = BTreeMap::<&str, ComputeTotals>::new();
            for (id, m) in &metrics {
                let group = if id.starts_with("rv.") { "rv" } else { "other" };
                let total = totals.entry(group).or_default();
                total.consumed += m.consumed;
                total.calculations += m.calculations;
                total.repairs += m.repairs;
                total.errors += m.errors;
                total.compute_ns += m.compute_ns;
                total.repair_ns += m.repair_ns;
            }
            let health = self.handle.cache.health();
            let read_groups: Vec<_> = health
                .groups
                .iter()
                .map(|g| {
                    serde_json::json!({
                        "id":g.id,"members":g.members,"status":g.status,"as_of":g.as_of,
                        "pending_frames":g.pending_frames,"skipped_frames":g.skipped_frames
                    })
                })
                .collect();
            let factors = health.states;
            let issues: Vec<_> = health
                .issues
                .iter()
                .map(|r| {
                    serde_json::json!({
                        "id":r.factor_id,"status":r.status,"reason":r.reason,"as_of":r.as_of
                    })
                })
                .collect();
            let inputs:Vec<_>=self.engine.store.inputs.iter().map(|(k,h)|serde_json::json!({"input":k,"records":h.records.len(),"revision":h.revision,"epoch":h.epoch,"progress":h.progress,"complete_from":h.complete_from,"blocked":h.blocked,"duplicates":h.duplicates,"late":h.late,"outside":h.outside})).collect();
            let diagnostics = serde_json::json!({"kind":"factor_health","timestamp_ns":now,"factors":factors,"issues":issues,"compute_totals":totals,"inputs":inputs,"read_groups":read_groups,"pending":self.pending(),"publication_groups":self.publisher.group_count(),"deliveries":self.publisher.deliveries,"cache_reads":self.publisher.cache_reads});
            tracing::info!(diagnostics=%diagnostics,"factor health");
            *self.handle.diagnostics.write().unwrap() = diagnostics;
            self.last_diagnostic = Instant::now();
        }
        deliveries
    }
}
pub struct FactorService {
    pub handle: FactorHandle,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl FactorService {
    pub fn start(config: &FactorConfig, feed: &FactorFeed) -> Result<Option<Self>> {
        if config.definitions.is_empty() {
            return Ok(None);
        }
        let mut host = FactorHost::new(config, feed)?;
        let handle = host.handle();
        let notify = Arc::new(tokio::sync::Notify::new());
        let wake = notify.clone();
        host.receiver.bind_waker(move || wake.notify_one());
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let interval = config
            .subscriptions
            .iter()
            .map(|s| s.publish_interval_ns as u64)
            .min()
            .unwrap_or(100_000_000)
            .min(100_000_000);
        let task = tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_nanos(interval));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {_= &mut stopped=>break,_=notify.notified()=>{},_=timer.tick()=>{}}
                host.pump(pm_market_data::time::now_ns());
                if host.pending() {
                    notify.notify_one();
                    tokio::task::yield_now().await;
                }
            }
            host.receiver.unbind_waker();
        });
        Ok(Some(Self {
            handle,
            stop: Some(stop),
            task: Some(task),
        }))
    }
    pub async fn close(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}
impl Drop for FactorService {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}
