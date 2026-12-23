use crate::{
    Result,
    count_mark_rv::FrozenFile,
    error::ensure,
    har_fhs::EmpiricalDistribution,
    numerics::{nonnegative_finite, positive_finite},
    storage,
};
use ndarray::{Array1, Array2};
use ndarray_npy::NpzReader;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, io::Cursor, path::Path};

pub const BUCKET_ENDS: [usize; 12] = [5, 15, 30, 60, 90, 120, 150, 180, 210, 240, 270, 300];
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FhsCalibration {
    #[default]
    Weekly,
    Off,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WeeklyCalibration {
    pub source_model_cut_ns: i64,
    pub window_start_ns: i64,
    pub window_end_ns: i64,
    pub max_label_ns: i64,
    pub applicable_from_ns: i64,
    pub widths: Vec<f64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivityFhsManifest {
    pub artifact_type: String,
    pub schema_version: u32,
    pub symbol: String,
    pub model_version: String,
    pub shape_rv_version: String,
    pub settlement: String,
    pub variance_unit: String,
    pub activity_window: usize,
    pub trained_until_ns: i64,
    pub train_start_ns: i64,
    pub bucket_ends: Vec<usize>,
    pub cuts: Vec<u32>,
    pub median_removed: bool,
    pub cdf_shrink: usize,
    pub probability_shrink: usize,
    pub subsecond_rule: String,
    pub calibration: WeeklyCalibration,
    pub data: FrozenFile,
    pub sources: BTreeMap<String, String>,
}
impl ActivityFhsManifest {
    pub fn validate(&self) -> Result<()> {
        ensure(
            self.artifact_type == "pm_models.activity_fhs" && self.schema_version == 1,
            "unsupported activity FHS format",
        )?;
        ensure(
            !self.symbol.is_empty()
                && !self.model_version.is_empty()
                && !self.shape_rv_version.is_empty(),
            "missing activity FHS identity",
        )?;
        ensure(
            self.settlement == "terminal"
                && self.variance_unit == "per_second_log_return_variance"
                && self.activity_window == 60
                && self.bucket_ends == BUCKET_ENDS,
            "incompatible activity FHS capability",
        )?;
        ensure(
            !self.median_removed
                && self.cdf_shrink == 1200
                && self.probability_shrink == 600
                && self.subsecond_rule == "q=1-(1-q1)^T;p0=p01^T;one_second_shape",
            "incompatible frozen FHS shape definition",
        )?;
        ensure(
            self.cuts.len() == 4
                && self.cuts.windows(2).all(|v| v[0] <= v[1])
                && self.cuts[3] <= 60,
            "invalid activity cuts",
        )?;
        ensure(
            self.train_start_ns >= 0 && self.train_start_ns < self.trained_until_ns,
            "invalid FHS training window",
        )?;
        let c = &self.calibration;
        ensure(
            c.widths.len() == 12
                && c.widths
                    .iter()
                    .all(|v| v.is_finite() && (0.6..=1.5).contains(v)),
            "invalid weekly widths",
        )?;
        ensure(
            c.source_model_cut_ns >= 0
                && c.source_model_cut_ns <= c.window_start_ns
                && c.window_start_ns < c.max_label_ns
                && c.max_label_ns < c.window_end_ns
                && c.window_end_ns <= c.applicable_from_ns
                && self.trained_until_ns < c.applicable_from_ns,
            "invalid or future weekly calibration labels",
        )?;
        ensure(
            c.max_label_ns <= self.trained_until_ns,
            "weekly labels exceed frozen FHS boundary",
        )?;
        ensure(
            !self.sources.is_empty()
                && self
                    .sources
                    .values()
                    .all(|s| s.len() == 64 && s.bytes().all(|c| c.is_ascii_hexdigit())),
            "missing FHS source identity",
        )
    }
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let m: Self = storage::read_manifest(path.as_ref())?;
        m.validate()?;
        Ok(m)
    }
}

pub struct ActivityFhsArtifact {
    pub manifest: ActivityFhsManifest,
    pub calibration: FhsCalibration,
    q: Array2<f64>,
    p0: Array2<f64>,
    curves: Vec<Vec<EmpiricalDistribution>>,
    pub last_price: Option<ActivityFhsPrice>,
}
#[derive(Clone, Copy, Debug, Serialize)]
pub struct ActivityFhsPrice {
    pub up_probability: f64,
    pub z_threshold: f64,
    pub activity_changes_60: u32,
    pub activity_group: usize,
    pub bucket_end: usize,
    pub q: f64,
    pub p0: f64,
    pub k: f64,
    pub calibration: FhsCalibration,
    pub deterministic: bool,
}
impl ActivityFhsArtifact {
    pub fn load(directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref();
        let manifest = ActivityFhsManifest::load(directory)?;
        let mut archive = NpzReader::new(Cursor::new(manifest.data.read(directory)?))
            .map_err(|e| crate::ModelError::external("FHS NPZ", e))?;
        let q: Array2<f64> = archive
            .by_name("q.npy")
            .map_err(|e| crate::ModelError::external("FHS q", e))?;
        let p0: Array2<f64> = archive
            .by_name("p0.npy")
            .map_err(|e| crate::ModelError::external("FHS p0", e))?;
        let mut curves = Vec::new();
        for b in 0..12 {
            let mut groups = Vec::new();
            for g in 0..5 {
                let x: Array1<f64> = archive
                    .by_name(&format!("{b}_{g}_x.npy"))
                    .map_err(|e| crate::ModelError::external("FHS CDF x", e))?;
                let p: Array1<f64> = archive
                    .by_name(&format!("{b}_{g}_p.npy"))
                    .map_err(|e| crate::ModelError::external("FHS CDF p", e))?;
                // 工件已经在原坐标对称化；直接装入插值 CDF，避免再次居中。
                groups.push(EmpiricalDistribution {
                    raw_count: x.len(),
                    values: x.to_vec(),
                    cdf_probabilities: Some(p.to_vec()),
                });
            }
            curves.push(groups);
        }
        let a = Self {
            manifest,
            calibration: FhsCalibration::Weekly,
            q,
            p0,
            curves,
            last_price: None,
        };
        a.validate()?;
        Ok(a)
    }
    pub fn validate(&self) -> Result<()> {
        self.manifest.validate()?;
        ensure(
            self.q.shape() == [301, 5] && self.p0.shape() == [301, 5],
            "invalid FHS probability dimensions",
        )?;
        for t in 1..=300 {
            for g in 0..5 {
                let q = self.q[(t, g)];
                let p0 = self.p0[(t, g)];
                ensure(
                    q.is_finite()
                        && q > 0.
                        && q <= 1.
                        && p0.is_finite()
                        && (0.0..=1.0).contains(&p0),
                    "invalid FHS q/p0",
                )?;
            }
        }
        ensure(
            self.curves.len() == 12 && self.curves.iter().all(|g| g.len() == 5),
            "invalid FHS curve groups",
        )?;
        for curve in self.curves.iter().flatten() {
            curve.validate()?;
            let p = curve.cdf_probabilities.as_ref().unwrap();
            ensure(
                curve.values.len() >= 2
                    && curve.values.windows(2).all(|v| v[0] < v[1])
                    && p[0] == 0.
                    && *p.last().unwrap() == 1.,
                "invalid FHS CDF endpoints or coordinates",
            )?;
        }
        Ok(())
    }
    /// 同一帧只改变 K。复用已确定的活动分组、零质量和插值后的阈值。
    pub fn probability_at_scale(
        &self,
        p: &ActivityFhsPrice,
        spot: f64,
        strike: f64,
        scale: f64,
    ) -> f64 {
        if p.deterministic || scale == 1. {
            return p.up_probability;
        }
        let bucket = BUCKET_ENDS.partition_point(|v| *v < p.bucket_end);
        (1. - p.p0) * self.curves[bucket][p.activity_group].survival(p.z_threshold / scale)
            + p.p0 * crate::engine::deterministic(spot, strike)
    }
    pub fn price(
        &self,
        spot: f64,
        strike: f64,
        horizon: f64,
        rv: f64,
        changes: u32,
    ) -> Result<ActivityFhsPrice> {
        positive_finite(spot, "spot")?;
        positive_finite(strike, "strike")?;
        nonnegative_finite(rv, "rv_mean")?;
        ensure(
            horizon.is_finite() && horizon > 0. && horizon <= 300. && changes <= 60,
            "invalid activity FHS input",
        )?;
        let group = self.manifest.cuts.partition_point(|v| *v <= changes);
        let bucket = BUCKET_ENDS.partition_point(|v| (*v as f64) < horizon);
        let t = horizon.max(1.);
        let low = t.floor() as usize;
        let high = t.ceil() as usize;
        let weight = t - low as f64;
        let mut q = self.q[(low, group)] * (1. - weight) + self.q[(high, group)] * weight;
        let mut p0 = self.p0[(low, group)] * (1. - weight) + self.p0[(high, group)] * weight;
        if horizon < 1. {
            q = 1. - (1. - q).powf(horizon);
            p0 = p0.powf(horizon);
        }
        let k = match self.calibration {
            FhsCalibration::Weekly => self.manifest.calibration.widths[bucket],
            FhsCalibration::Off => 1.,
        };
        ensure((horizon * rv).is_finite(), "nonfinite total variance")?;
        let deterministic = horizon * rv <= 1e-12;
        let (up_probability, z_threshold) = if deterministic {
            (crate::engine::deterministic(spot, strike), f64::NAN)
        } else {
            ensure(q > 0., "zero subsecond motion probability")?;
            let width = k * (horizon * rv / q).sqrt();
            let z = (strike / spot).ln() / width;
            let p = (1. - p0) * self.curves[bucket][group].survival(z)
                + p0 * crate::engine::deterministic(spot, strike);
            (p, z)
        };
        ensure(
            up_probability.is_finite() && (0.0..=1.0).contains(&up_probability),
            "invalid activity FHS probability",
        )?;
        Ok(ActivityFhsPrice {
            up_probability,
            z_threshold,
            activity_changes_60: changes,
            activity_group: group,
            bucket_end: BUCKET_ENDS[bucket],
            q,
            p0,
            k,
            calibration: self.calibration,
            deterministic,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn artifact() -> ActivityFhsArtifact {
        let manifest: ActivityFhsManifest = serde_json::from_str(include_str!(
            "../tests/fixtures/predict_v2/fhs_manifest.json"
        ))
        .unwrap();
        let curve = EmpiricalDistribution {
            values: vec![-2., 0., 2.],
            raw_count: 3,
            cdf_probabilities: Some(vec![0., 0.5, 1.]),
        };
        ActivityFhsArtifact {
            manifest,
            calibration: FhsCalibration::Weekly,
            q: Array2::from_elem((301, 5), 0.9),
            p0: Array2::from_elem((301, 5), 0.2),
            curves: vec![vec![curve; 5]; 12],
            last_price: None,
        }
    }
    #[test]
    fn rejects_malformed_probabilities_cdfs_and_splits_ties() {
        let mut a = artifact();
        a.validate().unwrap();
        a.q[(1, 0)] = 0.;
        assert!(a.validate().is_err());
        a.q[(1, 0)] = 0.9;
        a.p0[(2, 1)] = 1.1;
        assert!(a.validate().is_err());
        a.p0[(2, 1)] = 0.2;
        a.curves[0][0].cdf_probabilities.as_mut().unwrap()[0] = 0.1;
        assert!(a.validate().is_err());
        let a = artifact();
        let p = a.price(100., 100., 8., 1e-8, 30).unwrap();
        assert_eq!(p.up_probability, 0.5);
    }
}
