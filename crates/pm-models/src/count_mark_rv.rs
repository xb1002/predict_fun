use crate::{
    Result,
    error::ensure,
    lightgbm::{Booster, LightGbm},
    numerics::nonnegative_finite,
    rv::{RvArtifactMetadata, RvPrediction, interpolate, required_horizons},
    storage,
};
use ndarray::Array2;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
};

pub const ARTIFACT_TYPE: &str = "pm_models.rv.count_mark";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenFile {
    pub file: String,
    pub bytes: u64,
    pub sha256: String,
}
impl FrozenFile {
    pub(crate) fn read(&self, directory: &Path) -> Result<Vec<u8>> {
        storage::verified_file(directory, &self.file, self.bytes, &self.sha256)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct NodeDescriptor {
    horizon_seconds: usize,
    count: FrozenFile,
    mark: FrozenFile,
    gamma_scale: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CountMarkManifest {
    pub artifact_type: String,
    pub schema_version: u32,
    pub metadata: RvArtifactMetadata,
    pub variance_unit: String,
    pub feature_precision: String,
    pub feature_version: String,
    pub time_mapping: String,
    pub count_features: Vec<String>,
    pub mark_features: Vec<String>,
    pub jump_threshold: f64,
    models: Vec<NodeDescriptor>,
    pub sources: BTreeMap<String, String>,
}

impl CountMarkManifest {
    pub fn load(directory: impl AsRef<Path>) -> Result<Self> {
        let value: Self = storage::read_manifest(directory.as_ref())?;
        value.validate()?;
        Ok(value)
    }
    pub fn validate(&self) -> Result<()> {
        ensure(
            self.artifact_type == ARTIFACT_TYPE && self.schema_version == 1,
            "unsupported count/mark artifact format",
        )?;
        self.metadata.validate()?;
        ensure(
            self.metadata.horizons == [30, 60, 120, 180, 240, 300]
                && self.metadata.required_history_rows == 3601
                && self.metadata.rv_floor.is_none(),
            "count/mark requires six fixed nodes, 3601 bars and no RV floor",
        )?;
        ensure(
            self.variance_unit == "per_second_log_return_variance"
                && self.feature_precision == "float32"
                && self.feature_version == "count_mark.v1"
                && self.time_mapping == "last_closed_bar_open_plus_1s",
            "incompatible count/mark unit, precision, feature or time contract",
        )?;
        ensure(
            self.count_features.len() == 56 && self.mark_features.len() == 62,
            "invalid count/mark feature dimensions",
        )?;
        for names in [&self.count_features, &self.mark_features] {
            ensure(
                names.iter().all(|s| !s.is_empty())
                    && names.iter().collect::<BTreeSet<_>>().len() == names.len(),
                "invalid count/mark feature names",
            )?;
        }
        nonnegative_finite(self.jump_threshold, "jump_threshold")?;
        ensure(
            self.models.len() == 6
                && self.models.iter().map(|m| m.horizon_seconds).eq(self
                    .metadata
                    .horizons
                    .iter()
                    .copied()),
            "count/mark node mismatch",
        )?;
        let mut files = BTreeSet::new();
        for m in &self.models {
            ensure(
                m.gamma_scale.is_finite() && m.gamma_scale > 0.,
                "invalid gamma_scale",
            )?;
            for f in [&m.count, &m.mark] {
                storage::local_file(&f.file)?;
                ensure(
                    files.insert(&f.file)
                        && f.bytes > 0
                        && f.sha256.len() == 64
                        && f.sha256.bytes().all(|c| c.is_ascii_hexdigit()),
                    "invalid model file identity",
                )?;
            }
        }
        ensure(
            !self.sources.is_empty()
                && self
                    .sources
                    .values()
                    .all(|s| s.len() == 64 && s.bytes().all(|c| c.is_ascii_hexdigit())),
            "missing count/mark provenance",
        )
    }
    pub fn feature_names(&self) -> Vec<String> {
        self.count_features
            .iter()
            .map(|s| format!("count.{s}"))
            .chain(self.mark_features.iter().map(|s| format!("mark.{s}")))
            .collect()
    }
}

pub struct CountMarkNode {
    count: Booster,
    mark: Booster,
    pub gamma_scale: f64,
}
pub struct CountMarkRvArtifact {
    pub manifest: CountMarkManifest,
    pub models: Vec<CountMarkNode>,
}
#[derive(Clone, Copy, Debug, Serialize)]
pub struct CountMarkOutput {
    pub count: f64,
    pub mark: f64,
    pub variance: f64,
}

impl CountMarkRvArtifact {
    pub fn load(directory: impl AsRef<Path>, api: &Arc<LightGbm>) -> Result<Self> {
        let directory = directory.as_ref();
        let manifest = CountMarkManifest::load(directory)?;
        let mut models = Vec::new();
        for m in &manifest.models {
            let count = api.load_model(
                &String::from_utf8(m.count.read(directory)?)
                    .map_err(|e| crate::ModelError::external("count model UTF-8", e))?,
            )?;
            let mark = api.load_model(
                &String::from_utf8(m.mark.read(directory)?)
                    .map_err(|e| crate::ModelError::external("mark model UTF-8", e))?,
            )?;
            ensure(
                count.num_features()? == 56 && mark.num_features()? == 62,
                "count/mark tree feature dimensions mismatch",
            )?;
            models.push(CountMarkNode {
                count,
                mark,
                gamma_scale: m.gamma_scale,
            });
        }
        Ok(Self { manifest, models })
    }
    pub fn predict_heads(&self, index: usize, row: &[f64]) -> Result<CountMarkOutput> {
        ensure(
            row.len() == 118 && row.iter().all(|v| v.is_finite() && (*v as f32).is_finite()),
            "invalid count/mark feature row",
        )?;
        let model = self
            .models
            .get(index)
            .ok_or_else(|| crate::ModelError::Invalid("unknown count/mark node".into()))?;
        // Python Booster.predict 与 C API 的 normal 结果均已完成目标变换。
        let count = model.count.predict(
            &Array2::from_shape_vec(
                (1, 56),
                row[..56].iter().map(|v| f64::from(*v as f32)).collect(),
            )
            .unwrap(),
        )?[0];
        let mark = model.mark.predict(
            &Array2::from_shape_vec(
                (1, 62),
                row[56..].iter().map(|v| f64::from(*v as f32)).collect(),
            )
            .unwrap(),
        )?[0];
        ensure(
            count.is_finite() && (0.0..=1.0).contains(&count) && mark.is_finite() && mark > 0.,
            "invalid count/mark prediction",
        )?;
        let variance = count * mark * model.gamma_scale;
        nonnegative_finite(variance, "count/mark variance")?;
        Ok(CountMarkOutput {
            count,
            mark,
            variance,
        })
    }
    pub fn predict_rows(
        &self,
        rows: &BTreeMap<usize, Vec<f64>>,
        horizon: f64,
        timestamp_ns: i64,
    ) -> Result<RvPrediction> {
        let mut values = BTreeMap::new();
        for index in required_horizons(&self.manifest.metadata.horizons, horizon)? {
            let h = self.manifest.metadata.horizons[index];
            let row = rows.get(&h).ok_or_else(|| {
                crate::ModelError::Invalid("missing count/mark horizon row".into())
            })?;
            values.insert(h, self.predict_heads(index, row)?.variance);
        }
        let rv_mean = interpolate(&values, horizon);
        Ok(RvPrediction {
            timestamp_ns,
            horizon_seconds: horizon,
            rv_mean,
            raw_rv_mean: rv_mean,
        })
    }
}
