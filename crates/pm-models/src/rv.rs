use crate::{
    ModelError, NS_PER_SECOND, Result,
    data::Bar,
    error::ensure,
    features::{build_feature_frame, build_rv_feature_rows},
    lightgbm::{Booster, LightGbm},
    numerics::{nonnegative_finite, positive_finite},
    storage,
};
use ndarray::Array2;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    io::Write,
    path::Path,
    sync::Arc,
    time::Instant,
};

pub const ARTIFACT_TYPE: &str = "pm_models.rv.native";
pub const SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct RvArtifactMetadata {
    pub symbol: String,
    pub trained_until_ns: i64,
    pub model_version: String,
    pub horizons: Vec<usize>,
    pub required_history_rows: usize,
    pub rv_floor: Option<f64>,
}
impl RvArtifactMetadata {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure(
            !self.symbol.trim().is_empty() && !self.model_version.trim().is_empty(),
            "RV symbol/model_version 不能为空",
        )?;
        ensure(self.trained_until_ns >= 0, "RV trained_until_ns 不能为负")?;
        ensure(
            !self.horizons.is_empty()
                && self.horizons[0] > 0
                && self.horizons.windows(2).all(|p| p[0] < p[1]),
            "RV horizons 必须是递增唯一正整数",
        )?;
        ensure(
            self.required_history_rows > 3600.max(*self.horizons.last().unwrap()),
            "RV required_history_rows 不足以构造特征",
        )?;
        if let Some(floor) = self.rv_floor {
            nonnegative_finite(floor, "rv_floor")?;
        }
        Ok(())
    }
}

pub struct RvHorizonModel {
    pub horizon_seconds: usize,
    pub model: Booster,
    pub feature_names: Vec<String>,
    pub past_rv_feature: String,
    pub jump_threshold: f64,
}

pub struct RvArtifact {
    pub metadata: RvArtifactMetadata,
    pub models: Vec<RvHorizonModel>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RvManifest {
    artifact_type: String,
    schema_version: u32,
    #[serde(flatten)]
    pub metadata: RvArtifactMetadata,
    pub models: Vec<ModelDescriptor>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelDescriptor {
    pub horizon_seconds: usize,
    model_file: String,
    pub feature_names: Vec<String>,
    past_rv_feature: String,
    pub jump_threshold: f64,
}

impl RvManifest {
    pub fn load(directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref();
        let raw: serde_json::Value = storage::read_manifest(directory)?;
        ensure(
            raw["artifact_type"] == ARTIFACT_TYPE && raw["schema_version"] == SCHEMA_VERSION,
            "仅支持原生 RV artifact；Python joblib v1/v2 不能在 Rust 中加载，请重新训练原生模型",
        )?;
        let manifest: RvManifest = serde_json::from_value(raw)?;
        manifest.metadata.validate()?;
        Ok(manifest)
    }
}

impl RvArtifact {
    pub fn read_metadata(directory: impl AsRef<Path>) -> Result<RvArtifactMetadata> {
        Ok(RvManifest::load(directory)?.metadata)
    }
    pub fn predict_rows(
        &self,
        rows: &BTreeMap<usize, Vec<f64>>,
        horizon: f64,
        timestamp_ns: i64,
    ) -> Result<RvPrediction> {
        let indices = required_horizons(&self.metadata.horizons, horizon)?;
        let mut values = BTreeMap::new();
        let mut raw_values = BTreeMap::new();
        for i in indices {
            let model = &self.models[i];
            let row = rows
                .get(&model.horizon_seconds)
                .ok_or_else(|| ModelError::Invalid("missing RV horizon row".into()))?;
            let (raw, floored) = model.predict_row(row, self.metadata.rv_floor)?;
            values.insert(model.horizon_seconds, floored);
            raw_values.insert(model.horizon_seconds, raw);
        }
        Ok(RvPrediction {
            timestamp_ns,
            horizon_seconds: horizon,
            rv_mean: interpolate(&values, horizon),
            raw_rv_mean: interpolate(&raw_values, horizon),
        })
    }
    pub fn validate(&self) -> Result<()> {
        self.metadata.validate()?;
        let horizons = &self.metadata.horizons;
        ensure(
            self.models
                .iter()
                .map(|model| model.horizon_seconds)
                .eq(horizons.iter().copied()),
            "RV metadata horizons 与模型不一致",
        )?;
        for model in &self.models {
            ensure(
                !model.feature_names.is_empty()
                    && model.feature_names.iter().collect::<BTreeSet<_>>().len()
                        == model.feature_names.len(),
                "RV 特征名必须非空且唯一",
            )?;
            ensure(
                model.feature_names.contains(&model.past_rv_feature),
                "past_rv_feature 不在 feature_names 中",
            )?;
            ensure(
                model.model.num_features()? == model.feature_names.len(),
                "原生模型特征数量与 manifest 不一致",
            )?;
            nonnegative_finite(model.jump_threshold, "jump_threshold")?;
        }
        Ok(())
    }

    pub fn save(&self, directory: impl AsRef<Path>) -> Result<()> {
        self.validate()?;
        let directory = directory.as_ref();
        storage::create_artifact_dir(directory)?;
        let mut descriptors = Vec::new();
        for model in &self.models {
            let model_file = format!("horizon_{}.txt", model.horizon_seconds);
            storage::create_file(&directory.join(&model_file))?
                .write_all(model.model.to_model_string()?.as_bytes())?;
            descriptors.push(ModelDescriptor {
                horizon_seconds: model.horizon_seconds,
                model_file,
                feature_names: model.feature_names.clone(),
                past_rv_feature: model.past_rv_feature.clone(),
                jump_threshold: model.jump_threshold,
            });
        }
        storage::write_manifest(
            directory,
            &RvManifest {
                artifact_type: ARTIFACT_TYPE.into(),
                schema_version: SCHEMA_VERSION,
                metadata: self.metadata.clone(),
                models: descriptors,
            },
        )
    }

    pub fn load(directory: impl AsRef<Path>, api: &Arc<LightGbm>) -> Result<Self> {
        let directory = directory.as_ref();
        let manifest = RvManifest::load(directory)?;
        let mut models = Vec::new();
        for descriptor in manifest.models {
            storage::local_file(&descriptor.model_file)?;
            models.push(RvHorizonModel {
                horizon_seconds: descriptor.horizon_seconds,
                model: api
                    .load_model(&fs::read_to_string(directory.join(descriptor.model_file))?)?,
                feature_names: descriptor.feature_names,
                past_rv_feature: descriptor.past_rv_feature,
                jump_threshold: descriptor.jump_threshold,
            });
        }
        let artifact = Self {
            metadata: manifest.metadata,
            models,
        };
        artifact.validate()?;
        Ok(artifact)
    }
}

impl RvHorizonModel {
    /// 旧 Bar 入口与因子入口共享同一数值执行及后处理。
    pub fn predict_row(&self, row: &[f64], floor: Option<f64>) -> Result<(f64, f64)> {
        ensure(
            row.len() == self.feature_names.len() && row.iter().all(|v| v.is_finite()),
            "invalid RV feature row",
        )?;
        if let Some(floor) = floor {
            nonnegative_finite(floor, "rv_floor")?;
        }
        let index = self
            .feature_names
            .iter()
            .position(|n| n == &self.past_rv_feature)
            .ok_or_else(|| ModelError::Invalid("missing past-RV feature".into()))?;
        nonnegative_finite(row[index], "past_rv")?;
        let matrix = Array2::from_shape_vec((1, row.len()), row.to_vec()).unwrap();
        let prediction = self.model.predict(&matrix)?[0];
        let raw = prediction.exp() * row[index];
        ensure(raw.is_finite(), "RV 模型产生无效预测")?;
        let raw = raw.max(0.0);
        Ok((raw, floor.map_or(raw, |f| raw.max(f))))
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct RvInputTime {
    pub bar_label_ns: i64,
    pub as_of: i64,
    pub visible_at: i64,
    pub prediction_origin: i64,
}
impl RvInputTime {
    pub fn from_frame(as_of: i64, visible_at: i64) -> Result<Self> {
        let bar_label_ns = as_of
            .checked_sub(NS_PER_SECOND)
            .ok_or_else(|| ModelError::Invalid("RV timestamp overflow".into()))?;
        ensure(
            bar_label_ns > 0 && visible_at >= as_of,
            "invalid RV bar boundary or visibility",
        )?;
        Ok(Self {
            bar_label_ns,
            as_of,
            visible_at,
            prediction_origin: bar_label_ns,
        })
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct RvPrediction {
    pub timestamp_ns: i64,
    pub horizon_seconds: f64,
    pub rv_mean: f64,
    pub raw_rv_mean: f64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct RvUpdateProfile {
    pub enabled: bool,
    pub generation: u64,
    pub features_ns: u64,
    pub inference_ns: u64,
}

/// 后台预测发布的完整小缓存；不包含 LightGBM handle 或 OHLCV 历史。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct ActivityContext {
    pub changes_60: u32,
    pub source_time_ns: i64,
    pub frame_revision: u64,
}

/// 后台预测发布的完整小缓存；不包含 LightGBM handle 或 OHLCV 历史。
#[derive(Clone, Debug)]
pub struct RvCacheSnapshot {
    pub metadata: RvArtifactMetadata,
    pub latest_bar_ns: Option<i64>,
    pub history_rows: usize,
    pub missing_seconds: i64,
    pub prediction_timestamp_ns: Option<i64>,
    pub values: BTreeMap<usize, f64>,
    pub raw_values: BTreeMap<usize, f64>,
    pub profile: RvUpdateProfile,
    pub activity: Option<ActivityContext>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RvDiagnosticSnapshot {
    pub history_rows: usize,
    pub required_history_rows: usize,
    pub unrepaired_missing_seconds: i64,
    pub latest_bar_ns: Option<i64>,
    pub prediction_timestamp_ns: Option<i64>,
    pub prediction_age_ns: Option<i128>,
    pub history_ready: bool,
    pub prediction_ready: bool,
    pub model_version: String,
    pub values: BTreeMap<usize, f64>,
    pub raw_values: BTreeMap<usize, f64>,
    pub activity: Option<ActivityContext>,
}

#[derive(Clone, Copy, Default)]
struct RemoteHistory {
    latest_bar_ns: Option<i64>,
    rows: usize,
    missing_seconds: i64,
}

pub struct FastRvRuntime {
    pub update_profile: RvUpdateProfile,
    artifact: Option<RvArtifact>,
    metadata: RvArtifactMetadata,
    remote_history: Option<RemoteHistory>,
    history: VecDeque<Bar>,
    capacity: usize,
    max_prediction_age_ns: i64,
    prediction_timestamp: Option<i64>,
    values: BTreeMap<usize, f64>,
    raw_values: BTreeMap<usize, f64>,
    activity: Option<ActivityContext>,
}

impl FastRvRuntime {
    pub fn prediction_cache(
        metadata: RvArtifactMetadata,
        max_prediction_age_ns: i64,
    ) -> Result<Self> {
        metadata.validate()?;
        ensure(max_prediction_age_ns >= 0, "max_prediction_age_ns 不能为负")?;
        let capacity = metadata
            .required_history_rows
            .checked_add(16)
            .ok_or_else(|| ModelError::Invalid("required_history_rows 溢出".into()))?;
        Ok(Self {
            update_profile: RvUpdateProfile::default(),
            artifact: None,
            metadata,
            remote_history: Some(RemoteHistory::default()),
            history: VecDeque::new(),
            capacity,
            max_prediction_age_ns,
            prediction_timestamp: None,
            values: BTreeMap::new(),
            raw_values: BTreeMap::new(),
            activity: None,
        })
    }
    pub fn new(artifact: RvArtifact, max_prediction_age_ns: i64) -> Result<Self> {
        artifact.validate()?;
        ensure(max_prediction_age_ns >= 0, "max_prediction_age_ns 不能为负")?;
        let capacity = artifact
            .metadata
            .required_history_rows
            .checked_add(16)
            .ok_or_else(|| ModelError::Invalid("required_history_rows 溢出".into()))?;
        Ok(Self {
            update_profile: RvUpdateProfile::default(),
            metadata: artifact.metadata.clone(),
            artifact: Some(artifact),
            remote_history: None,
            history: VecDeque::with_capacity(capacity),
            capacity,
            max_prediction_age_ns,
            prediction_timestamp: None,
            values: BTreeMap::new(),
            raw_values: BTreeMap::new(),
            activity: None,
        })
    }

    pub fn metadata(&self) -> &RvArtifactMetadata {
        &self.metadata
    }
    pub fn activity_context(&self, timestamp_ns: i64) -> Option<&ActivityContext> {
        self.activity
            .as_ref()
            .filter(|_| self.can_predict(timestamp_ns))
    }
    pub fn max_prediction_age_ns(&self) -> i64 {
        self.max_prediction_age_ns
    }
    pub fn ready(&self) -> bool {
        self.prediction_timestamp.is_some()
    }
    pub fn history_ready(&self) -> bool {
        self.history_rows() >= self.metadata.required_history_rows
    }
    pub fn latest_timestamp_ns(&self) -> Option<i64> {
        self.remote_history.map_or_else(
            || self.history.back().map(|bar| bar.timestamp_ns),
            |h| h.latest_bar_ns,
        )
    }
    fn history_rows(&self) -> usize {
        self.remote_history.map_or(self.history.len(), |h| h.rows)
    }
    fn missing_seconds(&self) -> i64 {
        if let Some(history) = self.remote_history {
            return history.missing_seconds;
        }
        let mut previous: Option<i64> = None;
        let mut missing = 0;
        for bar in self
            .history
            .iter()
            .rev()
            .take(self.metadata.required_history_rows)
        {
            if let Some(timestamp) = previous {
                missing += ((timestamp - bar.timestamp_ns) / NS_PER_SECOND - 1).max(0);
            }
            previous = Some(bar.timestamp_ns);
        }
        missing
    }
    pub fn cache_snapshot(&self) -> RvCacheSnapshot {
        RvCacheSnapshot {
            metadata: self.metadata.clone(),
            latest_bar_ns: self.latest_timestamp_ns(),
            history_rows: self.history_rows(),
            missing_seconds: self.missing_seconds(),
            prediction_timestamp_ns: self.prediction_timestamp,
            values: self.values.clone(),
            raw_values: self.raw_values.clone(),
            profile: self.update_profile.clone(),
            activity: self.activity,
        }
    }
    /// 仅启动交接时复制历史；运行中的主线程只保存预测缓存与历史计数。
    pub fn history_bars(&self) -> Vec<Bar> {
        self.history.iter().copied().collect()
    }
    pub fn into_prediction_cache(mut self) -> Self {
        let snapshot = self.cache_snapshot();
        self.artifact = None;
        self.history = VecDeque::new();
        self.remote_history = Some(RemoteHistory {
            latest_bar_ns: snapshot.latest_bar_ns,
            rows: snapshot.history_rows,
            missing_seconds: snapshot.missing_seconds,
        });
        self
    }
    pub fn apply_cache(&mut self, snapshot: RvCacheSnapshot) -> Result<()> {
        ensure(
            self.remote_history.is_some(),
            "只有主线程预测缓存可以接收后台结果",
        )?;
        ensure(snapshot.metadata == self.metadata, "后台 RV 模型身份不匹配")?;
        if let Some(context) = snapshot.activity {
            ensure(
                context.changes_60 <= 60
                    && snapshot
                        .prediction_timestamp_ns
                        .and_then(|t| t.checked_add(NS_PER_SECOND))
                        == Some(context.source_time_ns),
                "activity and RV source boundaries mismatch",
            )?;
        }
        ensure(
            snapshot.values.keys().eq(snapshot.raw_values.keys()),
            "后台 RV 期限缓存不一致",
        )?;
        ensure(
            snapshot.prediction_timestamp_ns.is_none() || !snapshot.values.is_empty(),
            "后台 RV 预测缓存为空",
        )?;
        ensure(
            snapshot
                .values
                .values()
                .chain(snapshot.raw_values.values())
                .all(|v| v.is_finite() && *v >= 0.0),
            "后台 RV 预测值无效",
        )?;
        let observed = self.remote_history.expect("已验证远端缓存");
        self.remote_history = Some(if observed.latest_bar_ns > snapshot.latest_bar_ns {
            observed
        } else {
            RemoteHistory {
                latest_bar_ns: snapshot.latest_bar_ns,
                rows: snapshot.history_rows,
                missing_seconds: snapshot.missing_seconds,
            }
        });
        self.prediction_timestamp = snapshot.prediction_timestamp_ns;
        self.values = snapshot.values;
        self.raw_values = snapshot.raw_values;
        self.update_profile = snapshot.profile;
        self.activity = snapshot.activity;
        Ok(())
    }
    pub fn diagnostic_snapshot(&self, now: i64) -> serde_json::Value {
        serde_json::to_value(self.diagnostic_state(now)).expect("RV 诊断可以序列化")
    }
    pub fn diagnostic_state(&self, now: i64) -> RvDiagnosticSnapshot {
        RvDiagnosticSnapshot {
            history_rows: self.history_rows(),
            required_history_rows: self.metadata.required_history_rows,
            unrepaired_missing_seconds: self.missing_seconds(),
            latest_bar_ns: self.latest_timestamp_ns(),
            prediction_timestamp_ns: self.prediction_timestamp,
            prediction_age_ns: self
                .prediction_timestamp
                .map(|p| i128::from(now) - i128::from(p)),
            history_ready: self.history_ready(),
            prediction_ready: self.ready(),
            model_version: self.metadata.model_version.clone(),
            values: self.values.clone(),
            raw_values: self.raw_values.clone(),
            activity: self.activity,
        }
    }

    pub fn update_bar(&mut self, bar: Bar) -> Result<()> {
        if let Some(history) = &mut self.remote_history {
            positive_finite(bar.open, "bar open")?;
            ensure(bar.volume.is_finite(), "bar volume 必须有限")?;
            if history
                .latest_bar_ns
                .is_none_or(|last| bar.timestamp_ns > last)
            {
                history.rows = (history.rows + 1).min(self.capacity);
                history.latest_bar_ns = Some(bar.timestamp_ns);
            }
            return Ok(());
        }
        if self
            .history
            .back()
            .is_some_and(|last| bar.timestamp_ns < last.timestamp_ns)
        {
            return Ok(());
        }
        positive_finite(bar.open, "bar open")?;
        ensure(bar.volume.is_finite(), "bar volume 必须有限")?;
        if let Some(last) = self
            .history
            .back_mut()
            .filter(|last| last.timestamp_ns == bar.timestamp_ns)
        {
            *last = bar;
            return Ok(());
        }
        if self.history.len() == self.capacity {
            self.history.pop_front();
        }
        self.history.push_back(bar);
        Ok(())
    }

    pub fn update_prediction(&mut self, horizon_seconds: f64) -> Result<bool> {
        let artifact = self
            .artifact
            .as_ref()
            .ok_or_else(|| ModelError::Invalid("主线程 RV 缓存不能执行推理".into()))?;
        if !self.history_ready() {
            return Ok(false);
        }
        let data: Vec<_> = self.history.iter().copied().collect();
        let tail = &data[data.len() - self.metadata.required_history_rows..];
        ensure(
            tail.windows(2).all(|pair| {
                i128::from(pair[1].timestamp_ns) - i128::from(pair[0].timestamp_ns)
                    == i128::from(NS_PER_SECOND)
            }),
            "OHLCV 尾部时间序列不连续",
        )?;
        let indices = required_horizons(&self.metadata.horizons, horizon_seconds)?;
        let mut values = BTreeMap::new();
        let mut raw_values = BTreeMap::new();
        let mut features_ns = 0;
        let mut inference_ns = 0;
        let started = self.update_profile.enabled.then(Instant::now);
        let specifications: Vec<_> = indices
            .iter()
            .map(|&i| {
                let model = &artifact.models[i];
                (model.horizon_seconds, model.jump_threshold)
            })
            .collect();
        let feature_rows = build_rv_feature_rows(&data, &specifications)?;
        if let Some(started) = started {
            features_ns += started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        }
        for (index, features) in indices.into_iter().zip(feature_rows) {
            let started = self.update_profile.enabled.then(Instant::now);
            let model = &artifact.models[index];
            let row: Vec<_> = model
                .feature_names
                .iter()
                .map(|name| {
                    features
                        .get(name)
                        .copied()
                        .ok_or_else(|| ModelError::Invalid(format!("不支持的 RV 特征: {name}")))
                })
                .collect::<Result<_>>()?;
            if let Some(started) = started {
                features_ns += started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            }
            let started = self.update_profile.enabled.then(Instant::now);
            let (raw, floored) = model.predict_row(&row, self.metadata.rv_floor)?;
            if let Some(started) = started {
                inference_ns += started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            }
            raw_values.insert(model.horizon_seconds, raw);
            values.insert(model.horizon_seconds, floored);
        }
        self.prediction_timestamp = Some(data.last().unwrap().timestamp_ns);
        self.values = values;
        self.raw_values = raw_values;
        if self.update_profile.enabled {
            self.update_profile.generation += 1;
            self.update_profile.features_ns = features_ns;
            self.update_profile.inference_ns = inference_ns;
        }
        Ok(true)
    }

    pub fn can_predict(&self, timestamp_ns: i64) -> bool {
        self.prediction_timestamp.is_some_and(|prediction| {
            let age = i128::from(timestamp_ns) - i128::from(prediction);
            age >= 0 && age <= i128::from(self.max_prediction_age_ns)
        })
    }

    pub fn predict(&self, timestamp_ns: i64, horizon_seconds: f64) -> Result<RvPrediction> {
        let timestamp = self
            .prediction_timestamp
            .ok_or_else(|| ModelError::Invalid("RV 尚未完成首次预测".into()))?;
        required_horizons(&self.metadata.horizons, horizon_seconds)?;
        ensure(self.can_predict(timestamp_ns), "RV 预测已过期或来自未来")?;
        Ok(RvPrediction {
            timestamp_ns: timestamp,
            horizon_seconds,
            rv_mean: interpolate(&self.values, horizon_seconds),
            raw_rv_mean: interpolate(&self.raw_values, horizon_seconds),
        })
    }
}

pub fn required_horizons(horizons: &[usize], horizon: f64) -> Result<Vec<usize>> {
    ensure(!horizons.is_empty(), "RV horizons cannot be empty")?;
    ensure(
        horizon.is_finite() && horizon > 0.0 && horizon <= *horizons.last().unwrap() as f64,
        "horizon_seconds 超出 RV 范围",
    )?;
    if horizon <= horizons[0] as f64 {
        return Ok(vec![0]);
    }
    if let Some(index) = horizons.iter().position(|value| *value as f64 == horizon) {
        return Ok(vec![index]);
    }
    let right = horizons.partition_point(|value| (*value as f64) <= horizon);
    Ok(vec![right - 1, right])
}

pub(crate) fn interpolate(values: &BTreeMap<usize, f64>, horizon: f64) -> f64 {
    let first = values.first_key_value().unwrap();
    let last = values.last_key_value().unwrap();
    if horizon <= *first.0 as f64 {
        return *first.1;
    }
    if horizon >= *last.0 as f64 {
        return *last.1;
    }
    let (right, right_value) = values
        .iter()
        .find(|(key, _)| **key as f64 > horizon)
        .unwrap();
    let (left, left_value) = values.range(..*right).next_back().unwrap();
    left_value + (right_value - left_value) * ((horizon - *left as f64) / (*right - *left) as f64)
}

/// 离线训练/路径回放使用的批量 RV 预测，早期缺失历史保持 NaN。
pub fn predict_rv_series(
    artifact: &RvArtifact,
    data: &[Bar],
    horizons: &[usize],
) -> Result<BTreeMap<usize, Vec<f64>>> {
    let mut base = BTreeMap::new();
    for model in &artifact.models {
        let features =
            build_feature_frame(data, model.horizon_seconds, Some(model.jump_threshold))?;
        let raw = model
            .model
            .predict(&features.select(&model.feature_names)?)?;
        let past_index = features.column_index(&model.past_rv_feature)?;
        let restored = raw
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let rv = value.exp() * features.values[(index, past_index)];
                if rv.is_nan() {
                    rv
                } else {
                    artifact.metadata.rv_floor.map_or(rv, |floor| rv.max(floor))
                }
            })
            .collect::<Vec<_>>();
        base.insert(model.horizon_seconds, restored);
    }
    let mut result = BTreeMap::new();
    for horizon in horizons {
        let indices = required_horizons(&artifact.metadata.horizons, *horizon as f64)?;
        let left = artifact.metadata.horizons[indices[0]];
        let values = if indices.len() == 1 {
            base[&left].clone()
        } else {
            let right = artifact.metadata.horizons[indices[1]];
            let weight = (*horizon - left) as f64 / (right - left) as f64;
            base[&left]
                .iter()
                .zip(&base[&right])
                .map(|(l, r)| l + (r - l) * weight)
                .collect()
        };
        result.insert(*horizon, values);
    }
    Ok(result)
}
