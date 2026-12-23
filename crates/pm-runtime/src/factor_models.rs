//! 因子读者、有限后台任务与模型预测缓存的运行装配。
mod inputs;
pub(crate) mod width;

use anyhow::{Context, Result, ensure};
pub(crate) use inputs::prepare_factor_inputs;
use pm_contracts::{MarketContext, factors::*};
use pm_factors::engine::CacheHandle;
use pm_models::{
    lightgbm::LightGbm,
    rv::{ActivityContext, RvCacheSnapshot, RvInputTime, RvUpdateProfile, required_horizons},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, Condvar, Mutex},
    thread::JoinHandle,
    time::{Duration, Instant},
};

use width::RvModel;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ModelKind {
    Rv,
}
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RvMode {
    #[default]
    Legacy,
    Factor,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunConfig {
    pub id: String,
    pub group: String,
    pub artifact: PathBuf,
    pub kind: ModelKind,
    pub max_input_age_ms: u64,
}
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    pub runs: Vec<RunConfig>,
    pub rv_mode: RvMode,
    pub rv_run: Option<String>,
}
impl Config {
    pub(crate) fn selected_rv(&self) -> Result<Option<&RunConfig>> {
        match (self.rv_mode, &self.rv_run) {
            (RvMode::Legacy, None) => Ok(None),
            (RvMode::Factor, Some(id)) => self
                .runs
                .iter()
                .find(|r| &r.id == id && r.kind == ModelKind::Rv)
                .map(Some)
                .context("rvRun must select an RV run"),
            _ => anyhow::bail!("factor RV mode requires rvRun; legacy mode cannot select rvRun"),
        }
    }

    pub fn validate(&self) -> Result<()> {
        let mut ids = BTreeSet::new();
        for run in &self.runs {
            ensure!(
                !run.id.is_empty()
                    && !run.group.is_empty()
                    && ids.insert(&run.id)
                    && run.max_input_age_ms > 0
                    && run.max_input_age_ms <= i64::MAX as u64 / 1_000_000,
                "invalid factor model run"
            );
        }
        self.selected_rv()?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    Pending,
    Ready,
    Invalid,
    Stale,
    Failed,
    Stopped,
}
#[derive(Clone, Debug, PartialEq)]
struct RvRequest {
    market_id: String,
    start: i64,
    expiry: i64,
    horizon: f64,
    pair: Vec<usize>,
}
#[derive(Clone, Debug)]
pub struct Prediction {
    pub run_id: String,
    pub model_identity: String,
    pub generation: u64,
    pub sequence: u64,
    pub as_of: i64,
    pub prediction_origin: i64,
    pub visible_at: i64,
    pub computed_at: i64,
    pub valid_until: i64,
    pub input_token: FactorInputToken,
    pub frame_seq: u64,
    pub frame_revision: u64,
    pub revision: u64,
    pub unit: String,
    pub rv: Option<RvCacheSnapshot>,
    request: Option<RvRequest>,
    pub frame_wait_ns: u64,
    pub assembly_ns: u64,
    pub queue_ns: u64,

    pub inference_ns: u64,
    pub receive_ns: u64,
}
#[derive(Clone, Debug)]
pub struct PredictionView {
    pub status: Status,
    pub result: Option<Arc<Prediction>>,
    pub reason: Option<String>,
}
#[derive(Clone, Default, Debug, Serialize)]
pub struct Metrics {
    pub submitted: u64,
    pub completed: u64,
    pub coalesced: u64,
    pub rejected: u64,
    pub queue_high_water: usize,
}
struct Binding {
    config: RunConfig,
    rv_columns: BTreeMap<usize, Vec<usize>>,
    factor_ids: Vec<String>,
    horizons: Vec<usize>,
    max_rv_age: i64,
    activity_column: Option<usize>,
}
#[derive(Clone)]
struct Job {
    frame: Arc<FactorFrame>,
    rows: BTreeMap<usize, Vec<f64>>,
    activity: Option<ActivityContext>,
    request: Option<RvRequest>,
    visible_at: i64,
    queued: Instant,
    frame_wait_ns: u64,
    assembly_ns: u64,
    sequence: u64,
}
struct InferenceError {
    message: String,
    token: FactorInputToken,
    request: Option<RvRequest>,
}
struct ThreadHealth(Arc<(Mutex<State>, Condvar)>);
impl Drop for ThreadHealth {
    fn drop(&mut self) {
        let mut s = self.0.0.lock().unwrap_or_else(|e| e.into_inner());
        if !s.stop {
            s.failure = Some("native execution thread exited".into());
        }
        s.pending.iter_mut().for_each(|p| *p = None);
        s.running = None;
    }
}
#[derive(Default)]
struct State {
    stop: bool,
    pending: Vec<Option<Job>>,
    last: Vec<Option<(FactorInputToken, u64, u64, Option<RvRequest>)>>,
    requests: Vec<Option<RvRequest>>,
    results: Vec<Option<Arc<Prediction>>>,
    errors: Vec<Option<InferenceError>>,
    metrics: Metrics,
    sequence: u64,
    running: Option<usize>,
    failure: Option<String>,
    #[cfg(test)]
    delay: Duration,
    #[cfg(test)]
    fail: bool,
    #[cfg(test)]
    exit: bool,
}

#[derive(Clone)]
pub struct PredictionReader {
    factors: CacheHandle,
    bindings: Arc<Vec<Binding>>,
    aliases: Arc<BTreeMap<String, usize>>,
    shared: Arc<(Mutex<State>, Condvar)>,
    generation: u64,
    precompute_shorter: bool,
}

fn elapsed(at: Instant) -> u64 {
    at.elapsed().as_nanos().min(u64::MAX as u128) as u64
}
impl PredictionReader {
    pub fn metrics(&self) -> Metrics {
        self.shared.0.lock().unwrap().metrics.clone()
    }
    pub fn request_rv(&self, id: &str, market: &MarketContext, horizon: f64) -> Result<()> {
        let i = *self
            .aliases
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("unknown model run"))?;
        let b = &self.bindings[i];
        ensure!(b.config.kind == ModelKind::Rv, "run is not RV");
        let pair = required_horizons(&b.horizons, horizon)?
            .iter()
            .map(|i| b.horizons[*i])
            .collect::<Vec<_>>();
        ensure!(
            pair.iter().all(|h| b.rv_columns.contains_key(h)),
            "RV request has no configured factor binding"
        );
        ensure!(
            market.start_ns < market.expiry_ns && horizon.is_finite() && horizon > 0.0,
            "invalid RV request"
        );
        let mut state = self.shared.0.lock().unwrap();
        ensure!(
            !state.stop && state.failure.is_none(),
            "model service unavailable"
        );
        let mut request = RvRequest {
            market_id: market.market_id.clone(),
            start: market.start_ns,
            expiry: market.expiry_ns,
            horizon,
            pair,
        };
        // 例如剩余 30 秒时，原来的 [30, 60] 已含全部所需值。切换因子订阅会使当前帧失效。
        if state.requests[i].as_ref().is_some_and(|r| {
            r.start == request.start && r.covers(&request.market_id, request.expiry, &request.pair)
        }) {
            return Ok(());
        }
        if self.precompute_shorter {
            // 尾盘持单可能跨过任意期限边界。每个输入帧一次算齐剩余档位，避免切换订阅使整帧失效。
            request.include_shorter(&b.rv_columns);
        }
        let mut warm = request.pair.clone();
        // 剩余期限递减，提前计算下一档；没有更短档时最多保留所需两档。
        if let Some(h) = b.horizons.iter().copied().filter(|h| *h < warm[0]).max() {
            if b.rv_columns.contains_key(&h) {
                warm.push(h);
            }
        }
        let ids = warm
            .iter()
            .flat_map(|h| b.rv_columns[h].iter())
            .map(|index| b.factor_ids[*index].clone())
            .chain(b.activity_column.map(|index| b.factor_ids[index].clone()))
            .collect::<Vec<_>>();
        self.factors
            .request_members(&b.config.group, &b.config.id, &ids)?;
        state.requests[i] = Some(request);
        state.pending[i] = None;
        state.last[i] = None;
        Ok(())
    }
    pub fn read(&self, id: &str, now: i64) -> PredictionView {
        let Some(&i) = self.aliases.get(id) else {
            return PredictionView {
                status: Status::Invalid,
                result: None,
                reason: Some("unknown run".into()),
            };
        };
        let (stop, error, result, request) = {
            let s = self.shared.0.lock().unwrap();
            let error = s.failure.clone().or_else(|| {
                s.errors[i]
                    .as_ref()
                    .filter(|e| {
                        self.factors.is_current(&e.token)
                            && requests_match(&e.request, &s.requests[i])
                    })
                    .map(|e| e.message.clone())
            });
            (s.stop, error, s.results[i].clone(), s.requests[i].clone())
        };
        let status = if stop {
            Status::Stopped
        } else if error.is_some() {
            Status::Failed
        } else if let Some(p) = &result {
            if p.generation != self.generation
                || !self.factors.is_current(&p.input_token)
                || !requests_match(&p.request, &request)
            {
                Status::Invalid
            } else if now < p.as_of
                || now < p.visible_at
                || now < p.computed_at
                || now > p.valid_until
            {
                Status::Stale
            } else {
                Status::Ready
            }
        } else {
            Status::Pending
        };
        PredictionView {
            status,
            result,
            reason: error,
        }
    }
    fn pump(&self, now: i64) {
        for (i, b) in self.bindings.iter().enumerate() {
            let view = self.factors.read_frame(&b.config.group);
            let Some(frame) = view.frame else { continue };
            if !matches!(
                view.status,
                Some(FactorStatus::Ready | FactorStatus::Missing)
            ) || !self.factors.is_current(&frame.token)
            {
                continue;
            }
            if now < frame.as_of
                || now - frame.as_of > (b.config.max_input_age_ms * 1_000_000) as i64
            {
                continue;
            }
            let request = { self.shared.0.lock().unwrap().requests[i].clone() };
            if request.is_none() {
                continue;
            }
            if request.as_ref().is_some_and(|r| {
                frame.as_of - 1_000_000_000 < r.start
                    || frame.as_of - 1_000_000_000 >= r.expiry
                    || now < r.start
                    || now >= r.expiry
            }) {
                continue;
            }
            let identity = (
                frame.token.clone(),
                frame.frame_seq,
                frame.revision,
                request.clone(),
            );
            {
                let s = self.shared.0.lock().unwrap();
                if s.stop {
                    return;
                }
                if s.last[i].as_ref() == Some(&identity) {
                    continue;
                }
            }
            let started = Instant::now();
            let mut rows = BTreeMap::new();
            let rv_members: BTreeMap<_, _> = frame
                .members
                .iter()
                .map(|r| (r.factor_id.as_str(), r.as_ref()))
                .collect();
            let input = |index: usize| -> Option<f64> {
                let r = *rv_members.get(b.factor_ids[index].as_str())?;
                if r.status == FactorStatus::Ready {
                    r.value
                } else {
                    None
                }
            };
            let mut valid = true;
            if let Some(r) = &request {
                for h in &r.pair {
                    let row: Option<Vec<_>> =
                        b.rv_columns[h].iter().map(|index| input(*index)).collect();
                    if let Some(row) = row {
                        rows.insert(*h, row);
                    } else {
                        valid = false;
                    }
                }
            }
            let activity = if let Some(index) = b.activity_column {
                match input(index) {
                    Some(v) if v.is_finite() && (0.0..=60.0).contains(&v) && v.fract() == 0.0 => {
                        Some(ActivityContext {
                            changes_60: v as u32,
                            source_time_ns: frame.as_of,
                            frame_revision: frame.revision,
                        })
                    }
                    _ => {
                        valid = false;
                        None
                    }
                }
            } else {
                None
            };
            if !valid {
                continue;
            }
            let mut s = self.shared.0.lock().unwrap();
            if s.stop {
                return;
            }
            if !requests_match(&request, &s.requests[i]) {
                continue;
            }
            s.sequence += 1;
            let sequence = s.sequence;
            if s.pending[i].is_some() {
                s.metrics.coalesced += 1;
            }
            let completed_at = frame
                .members
                .iter()
                .filter_map(|r| r.computed_at)
                .max()
                .unwrap_or(now);
            if completed_at > now {
                continue;
            }
            s.pending[i] = Some(Job {
                frame,
                rows,
                activity,
                request,
                visible_at: now,
                queued: Instant::now(),
                frame_wait_ns: now.saturating_sub(completed_at) as u64,
                assembly_ns: elapsed(started),
                sequence,
            });
            s.last[i] = Some(identity);
            s.metrics.submitted += 1;
            s.metrics.queue_high_water = s
                .metrics
                .queue_high_water
                .max(s.pending.iter().filter(|p| p.is_some()).count());
            self.shared.1.notify_one();
        }
    }
    pub fn apply_rv(
        &self,
        id: &str,
        pricing: &mut pm_models::PricingEngine,
        market: &MarketContext,
        horizon: f64,
        now: i64,
    ) -> Result<bool> {
        self.request_rv(id, market, horizon)?;
        let view = self.read(id, now);
        if view.status != Status::Ready {
            return Ok(false);
        }
        let result = view.result.unwrap();
        if self.bindings[self.aliases[id]].activity_column.is_some()
            && !result
                .rv
                .as_ref()
                .and_then(|r| r.activity)
                .is_some_and(|a| {
                    a.source_time_ns == result.as_of && a.frame_revision == result.frame_revision
                })
        {
            return Ok(false);
        }
        let cache = result
            .rv
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("RV run returned no cache"))?;
        pricing.rv_runtime.apply_cache(cache.clone())?;
        Ok(true)
    }
    pub fn apply_rv_snapshot(
        &self,
        id: &str,
        pricing: &mut pm_models::PricingEngine,
        snapshot: &pm_contracts::MarketSnapshot,
    ) -> Result<bool> {
        let i = *self
            .aliases
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("unknown model run"))?;
        let b = &self.bindings[i];
        let horizon = pricing.prediction_horizon_seconds(snapshot);
        let pair = required_horizons(&b.horizons, horizon)?
            .iter()
            .map(|i| b.horizons[*i])
            .collect::<Vec<_>>();
        let view = self.read(id, snapshot.timestamp_ns);
        if view.status != Status::Ready {
            return Ok(false);
        }
        let result = view.result.unwrap();
        if !result
            .request
            .as_ref()
            .is_some_and(|r| r.covers(&snapshot.market_id, snapshot.expiry_ns, &pair))
        {
            return Ok(false);
        }
        if b.activity_column.is_some()
            && !result
                .rv
                .as_ref()
                .and_then(|r| r.activity)
                .is_some_and(|a| {
                    a.source_time_ns == result.as_of && a.frame_revision == result.frame_revision
                })
        {
            return Ok(false);
        }
        pricing.rv_runtime.apply_cache(
            result
                .rv
                .clone()
                .ok_or_else(|| anyhow::anyhow!("RV run returned no cache"))?,
        )?;
        Ok(true)
    }
}
impl RvRequest {
    fn include_shorter(&mut self, columns: &BTreeMap<usize, Vec<usize>>) {
        if let Some(&last) = self.pair.last() {
            self.pair = columns.range(..=last).map(|(&h, _)| h).collect();
        }
    }

    fn covers(&self, market: &str, expiry: i64, required: &[usize]) -> bool {
        self.market_id == market
            && self.expiry == expiry
            && !required.is_empty()
            && required.iter().all(|h| self.pair.contains(h))
    }
}

// 后台任务和发布结果仍严格匹配当前请求，不能接受旧任务回写。
fn compatible(a: &RvRequest, b: &RvRequest) -> bool {
    a.market_id == b.market_id && a.start == b.start && a.expiry == b.expiry && a.pair == b.pair
}
fn requests_match(a: &Option<RvRequest>, b: &Option<RvRequest>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => compatible(a, b),
        _ => false,
    }
}

enum Model {
    Rv(RvModel, String),
}
#[derive(Clone)]
pub struct PricingModels {
    pub reader: PredictionReader,
    pub rv_run: Option<String>,
}
impl PricingModels {
    pub fn new(reader: PredictionReader, config: &Config) -> Option<Self> {
        (config.rv_run.is_some()).then(|| Self {
            reader,
            rv_run: config.rv_run.clone(),
        })
    }

    /// 预测输入不晚于行情，且计算在行情到达后才完成。
    pub(crate) fn published_after_tick(&self, tick: i64, now: i64) -> bool {
        self.rv_run.as_ref().is_some_and(|id| {
            let view = self.reader.read(id, now);
            view.status == Status::Ready
                && view
                    .result
                    .is_some_and(|p| p.as_of <= tick && tick < p.computed_at)
        })
    }

    pub fn unavailable_reason(&self, now: i64) -> Option<&'static str> {
        if self
            .rv_run
            .as_ref()
            .is_some_and(|id| self.reader.read(id, now).status != Status::Ready)
        {
            return Some("factor_rv_input_unavailable");
        }
        None
    }
    fn inputs(
        &self,
        pricing: &mut pm_models::PricingEngine,
        s: &pm_contracts::MarketSnapshot,
    ) -> Result<bool> {
        match &self.rv_run {
            Some(id) => self.reader.apply_rv_snapshot(id, pricing, s),
            None => Ok(true),
        }
    }
    pub fn prepare(
        &self,
        pricing: &mut pm_models::PricingEngine,
        s: &pm_contracts::MarketSnapshot,
    ) -> Result<bool> {
        use pm_nautilus::pricing::LivePricer;
        let ready = self.inputs(pricing, s)?;
        Ok(ready && pricing.prepare(s)?)
    }
    pub fn price(
        &self,
        pricing: &mut pm_models::PricingEngine,
        s: &pm_contracts::MarketSnapshot,
    ) -> Result<pm_contracts::PricingResult> {
        self.try_price(pricing, s)?
            .ok_or_else(|| anyhow::anyhow!("factor model pricing input unavailable"))
    }
    pub fn try_price(
        &self,
        pricing: &mut pm_models::PricingEngine,
        s: &pm_contracts::MarketSnapshot,
    ) -> Result<Option<pm_contracts::PricingResult>> {
        Ok(self.try_frame(pricing, s)?.map(|f| f.result))
    }

    pub(crate) fn try_frame(
        &self,
        pricing: &mut pm_models::PricingEngine,
        s: &pm_contracts::MarketSnapshot,
    ) -> Result<Option<pm_models::engine::PricingFrame>> {
        let rv = self
            .rv_run
            .as_ref()
            .and_then(|id| self.reader.read(id, s.timestamp_ns).result);
        let ready = self.inputs(pricing, s)?;
        if !ready {
            return Ok(None);
        }
        let mut frame = pricing.price_frame(s)?;
        let now = s.timestamp_ns.max(pm_market_data::time::now_ns());
        if let Some(id) = &self.rv_run {
            let current = self.reader.read(id, now);
            if current.status != Status::Ready
                || !current
                    .result
                    .as_ref()
                    .zip(rv.as_ref())
                    .is_some_and(|(a, b)| a.sequence == b.sequence && a.generation == b.generation)
            {
                return Ok(None);
            }
            let identity = &current.result.as_ref().unwrap().model_identity;
            if let Some(diagnostics) = &mut frame.result.pricing_diagnostics {
                diagnostics["rv_model_identity"] = serde_json::json!(identity);
            }
        }
        Ok(Some(frame))
    }
    pub fn request_rv(&self, market: &MarketContext, horizon: f64) -> Result<()> {
        if let Some(id) = &self.rv_run {
            self.reader.request_rv(id, market, horizon)?;
        }
        Ok(())
    }
}

pub struct ModelService {
    pub reader: PredictionReader,
    coordinator: Option<tokio::task::JoinHandle<()>>,
    thread: Option<JoinHandle<()>>,
}
impl ModelService {
    pub fn start_for_runtime(
        config: &crate::config::RuntimeConfig,
        factors: CacheHandle,
    ) -> Result<Option<Self>> {
        let instrument = format!("{}USDT.BINANCE", config.symbol.to_ascii_uppercase());
        for run in &config.factor_models.runs {
            let group = run.read_group(&config.factors)?;
            ensure!(
                group
                    .members
                    .iter()
                    .flat_map(|d| &d.inputs)
                    .all(|i| i.key.instrument == instrument),
                "model run instrument differs from runtime symbol: {} expects {instrument}",
                run.id
            );
        }
        let activity_group = config
            .factor_models
            .selected_rv()?
            .filter(|_| config.model_kind.requires_activity())
            .map(|r| r.group.clone());
        Self::start_inner(
            &config.factor_models,
            &config.factors,
            factors,
            config.lightgbm_library.clone(),
            config.model_runtime.rv_max_age_ms,
            activity_group,
            config.strategy_name == pm_strategies::TAIL_V2,
        )
    }
    pub fn start(
        config: &Config,
        factor_config: &crate::factors::FactorConfig,
        factors: CacheHandle,
        library: Option<PathBuf>,
        rv_max_age_ms: u64,
    ) -> Result<Option<Self>> {
        Self::start_inner(
            config,
            factor_config,
            factors,
            library,
            rv_max_age_ms,
            None,
            false,
        )
    }
    fn start_inner(
        config: &Config,
        factor_config: &crate::factors::FactorConfig,
        factors: CacheHandle,
        library: Option<PathBuf>,
        rv_max_age_ms: u64,
        activity_group: Option<String>,
        precompute_shorter: bool,
    ) -> Result<Option<Self>> {
        config.validate()?;
        if config.runs.is_empty() {
            return Ok(None);
        }
        factor_config.compile()?;
        ensure!(
            rv_max_age_ms > 0 && rv_max_age_ms <= i64::MAX as u64 / 1_000_000,
            "invalid legacy RV age"
        );
        let runs = config.runs.clone();
        let factor_config = factor_config.clone();
        let shared = Arc::new((Mutex::new(State::default()), Condvar::new()));
        let state = shared.clone();
        let cache = factors.clone();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let generation = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let thread = std::thread::Builder::new()
            .name("pm-factor-models".into())
            .spawn(move || {
                let _health = ThreadHealth(state.clone());
                let loaded = (|| -> Result<_> {
                    let api = match library {
                        Some(p) => LightGbm::load(p)?,
                        None => LightGbm::from_env()?,
                    };
                    let mut models = Vec::new();
                    let mut bindings: Vec<Binding> = Vec::new();
                    let mut aliases = BTreeMap::new();
                    for mut run in runs {
                        run.artifact = std::fs::canonicalize(&run.artifact).with_context(|| {
                            format!("model run {}: {}", run.id, run.artifact.display())
                        })?;
                        if let Some(i) = bindings.iter().position(|b| {
                            b.config.group == run.group
                                && b.config.artifact == run.artifact
                                && b.config.kind == run.kind
                                && b.config.max_input_age_ms == run.max_input_age_ms
                        }) {
                            aliases.insert(run.id, i);
                            continue;
                        }
                        let group = run.read_group(&factor_config)?;
                        let (b, model) = Binding::load(
                            &run,
                            group,
                            &api,
                            rv_max_age_ms,
                            activity_group.as_deref() == Some(&run.group),
                        )
                        .with_context(|| format!("model run {} (group {})", run.id, run.group))?;
                        aliases.insert(run.id, bindings.len());
                        bindings.push(b);
                        models.push(model);
                    }
                    for b in &bindings {
                        {
                            cache.request_members(&b.config.group, &b.config.id, &[])?;
                        }
                    }
                    Ok((models, Arc::new(bindings), Arc::new(aliases)))
                })();
                let (models, bindings, aliases) = match loaded {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = ready_tx.send(Err(format!("{e:#}")));
                        return;
                    }
                };
                {
                    let mut s = state.0.lock().unwrap();
                    s.pending = vec![None; models.len()];
                    s.last = vec![None; models.len()];
                    s.requests = vec![None; models.len()];
                    s.results = vec![None; models.len()];
                    s.errors = (0..models.len()).map(|_| None).collect();
                }
                if ready_tx.send(Ok((bindings.clone(), aliases))).is_err() {
                    return;
                }
                let mut cursor = 0;
                loop {
                    let (i, job) = {
                        let mut s = state.0.lock().unwrap();
                        loop {
                            if s.stop {
                                return;
                            }
                            let next = (0..models.len())
                                .map(|n| (cursor + n) % models.len())
                                .find(|i| s.pending[*i].is_some());
                            if let Some(i) = next {
                                cursor = (i + 1) % models.len();
                                s.running = Some(i);
                                break (i, s.pending[i].take().unwrap());
                            }
                            s = state.1.wait(s).unwrap();
                        }
                    };
                    let queued = elapsed(job.queued);
                    let b = &bindings[i];
                    #[cfg(test)]
                    {
                        let (delay, exit) = {
                            let s = state.0.lock().unwrap();
                            (s.delay, s.exit)
                        };
                        if exit {
                            return;
                        }
                        std::thread::sleep(delay);
                    }
                    let computed = (|| -> Result<_> {
                        #[cfg(test)]
                        ensure!(
                            !state.0.lock().unwrap().fail,
                            "controlled inference failure"
                        );

                        let started = Instant::now();
                        let (rv, model_identity, origin, unit) = match &models[i] {
                            Model::Rv(m, identity) => {
                                let request = job.request.as_ref().unwrap();
                                let time =
                                    RvInputTime::from_frame(job.frame.as_of, job.visible_at)?;
                                let mut values = BTreeMap::new();
                                let mut raw_values = BTreeMap::new();
                                for h in &request.pair {
                                    let (raw, floored) = m.predict_row(*h, &job.rows[h])?;
                                    values.insert(*h, floored);
                                    raw_values.insert(*h, raw);
                                }
                                let snapshot = RvCacheSnapshot {
                                    metadata: m.metadata().clone(),
                                    latest_bar_ns: Some(time.bar_label_ns),
                                    history_rows: m.metadata().required_history_rows,
                                    missing_seconds: 0,
                                    prediction_timestamp_ns: Some(time.prediction_origin),
                                    values,
                                    raw_values,
                                    profile: RvUpdateProfile::default(),

                                    activity: job.activity,
                                };
                                (
                                    Some(snapshot),
                                    identity.clone(),
                                    time.prediction_origin,
                                    "variance_per_second",
                                )
                            }
                        };
                        let inference_ns = elapsed(started);
                        let computed_at = pm_market_data::time::now_ns();
                        let mut valid_until = job
                            .frame
                            .as_of
                            .checked_add((b.config.max_input_age_ms * 1_000_000) as i64)
                            .ok_or_else(|| anyhow::anyhow!("prediction time overflow"))?;
                        if let Some(r) = &job.request {
                            valid_until = valid_until.min(r.expiry.saturating_sub(1)).min(
                                origin
                                    .checked_add(b.max_rv_age)
                                    .ok_or_else(|| anyhow::anyhow!("RV age overflow"))?,
                            );
                        }
                        Ok(Prediction {
                            run_id: b.config.id.clone(),
                            model_identity,
                            generation,
                            sequence: job.sequence,
                            as_of: job.frame.as_of,
                            prediction_origin: origin,
                            visible_at: job.visible_at,
                            computed_at,
                            valid_until,
                            input_token: job.frame.token.clone(),
                            frame_seq: job.frame.frame_seq,
                            frame_revision: job.frame.revision,
                            revision: job.sequence,
                            unit: unit.into(),
                            rv,
                            request: job.request.clone(),
                            frame_wait_ns: job.frame_wait_ns,
                            assembly_ns: job.assembly_ns,
                            queue_ns: queued,

                            inference_ns,
                            receive_ns: 0,
                        })
                    })();
                    let receiving = Instant::now();
                    let current = cache.is_current(&job.frame.token);
                    let now = pm_market_data::time::now_ns();
                    let mut s = state.0.lock().unwrap();
                    s.running = None;
                    if s.stop {
                        return;
                    }
                    match computed {
                        Ok(mut p)
                            if current
                                && requests_match(&p.request, &s.requests[i])
                                && now <= p.valid_until
                                && s.results[i].as_ref().is_none_or(|old| {
                                    (p.as_of, p.sequence) > (old.as_of, old.sequence)
                                }) =>
                        {
                            p.receive_ns = elapsed(receiving);
                            s.results[i] = Some(Arc::new(p));
                            s.errors[i] = None;
                            s.metrics.completed += 1;
                        }
                        Ok(_) => s.metrics.rejected += 1,
                        Err(e) if current && requests_match(&job.request, &s.requests[i]) => {
                            s.errors[i] = Some(InferenceError {
                                message: e.to_string(),
                                token: job.frame.token.clone(),
                                request: job.request,
                            })
                        }
                        Err(_) => s.metrics.rejected += 1,
                    }
                }
            })?;
        let (bindings, aliases) = match ready_rx.recv() {
            Ok(Ok(v)) => v,
            other => {
                let _ = thread.join();
                return Err(anyhow::anyhow!(match other {
                    Ok(Err(e)) => e,
                    _ => "model initialization thread exited".into(),
                }));
            }
        };
        let reader = PredictionReader {
            factors,
            bindings,
            aliases,
            shared,
            generation,
            precompute_shorter,
        };
        let coordinator_reader = reader.clone();
        let coordinator = tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_millis(1));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                timer.tick().await;
                if coordinator_reader.shared.0.lock().unwrap().stop {
                    break;
                }
                coordinator_reader.pump(pm_market_data::time::now_ns());
            }
        });
        Ok(Some(Self {
            reader,
            coordinator: Some(coordinator),
            thread: Some(thread),
        }))
    }
    pub fn close(&mut self) {
        {
            let mut s = self.reader.shared.0.lock().unwrap();
            s.stop = true;
            s.pending.iter_mut().for_each(|p| *p = None);
        }
        self.reader.shared.1.notify_all();
        for b in self.reader.bindings.iter() {
            {
                let _ = self
                    .reader
                    .factors
                    .request_members(&b.config.group, &b.config.id, &[]);
            }
        }
        if let Some(task) = self.coordinator.take() {
            task.abort();
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
impl Drop for ModelService {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tail_reuses_one_request_across_all_configured_horizons() -> Result<()> {
        let nodes = [30, 60, 120, 180, 240, 300];
        let mut columns: BTreeMap<_, _> = nodes.iter().map(|&h| (h, vec![])).collect();
        let mut request = RvRequest {
            market_id: "btc".into(),
            start: 1,
            expiry: 301,
            horizon: 299.9,
            pair: vec![240, 300],
        };
        request.include_shorter(&columns);
        assert_eq!(request.pair, nodes);
        for t in (1..=3000).rev() {
            let required = required_horizons(&nodes, f64::from(t) / 10.)?
                .into_iter()
                .map(|i| nodes[i])
                .collect::<Vec<_>>();
            assert!(request.covers("btc", 301, &required));
        }
        // 中途启动只计算剩余期限。没有绑定的档位仍不得用于插值。
        request.pair = vec![60, 120];
        request.horizon = 61.;
        columns.remove(&30);
        request.include_shorter(&columns);
        assert_eq!(request.pair, [60, 120]);
        assert!(!request.covers("btc", 301, &[30, 60]));
        Ok(())
    }

    #[test]
    fn current_rv_request_covers_shorter_horizon_without_accepting_old_jobs() -> Result<()> {
        let nodes = [30, 60, 120];
        let request = |horizon| -> Result<RvRequest> {
            let pair = required_horizons(&nodes, horizon)?
                .into_iter()
                .map(|index| nodes[index])
                .collect();
            Ok(RvRequest {
                market_id: "m".into(),
                start: 1,
                expiry: 301,
                horizon,
                pair,
            })
        };
        let current = request(30.001)?;
        for h in [30.001, 30., 29.999, 0.001] {
            assert!(current.covers("m", 301, &request(h)?.pair));
        }
        assert!(!current.covers("other", 301, &[30]));
        assert!(!current.covers("m", 302, &[30]));
        assert!(!current.covers("m", 301, &[]));
        assert!(!request(60.01)?.covers("m", 301, &current.pair));
        assert!(!request(30.)?.covers("m", 301, &current.pair));
        assert!(!compatible(&current, &request(30.)?));
        Ok(())
    }
}
