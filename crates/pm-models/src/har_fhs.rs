use crate::{
    ModelError, Result,
    error::ensure,
    numerics::{
        interp, linspace, nonnegative_finite, positive_finite, quantile_sorted, sorted_finite,
        unique_grid,
    },
    storage,
};
use ndarray::Array1;
use ndarray_npy::{NpzReader, NpzWriter};
use serde::{Deserialize, Serialize};
use std::{fs::File, path::Path};

#[derive(Clone, Debug, PartialEq)]
pub struct EmpiricalDistribution {
    pub values: Vec<f64>,
    pub raw_count: usize,
    pub cdf_probabilities: Option<Vec<f64>>,
}

impl EmpiricalDistribution {
    pub fn from_samples(samples: &[f64]) -> Result<Self> {
        let values = sorted_finite(samples);
        ensure(!values.is_empty(), "经验分布需要有限样本")?;
        Ok(Self {
            raw_count: values.len(),
            values,
            cdf_probabilities: None,
        })
    }

    pub fn from_quantiles(samples: &[f64], count: usize, symmetrize: bool) -> Result<Self> {
        let raw = sorted_finite(samples);
        ensure(!raw.is_empty() && count > 0, "经验分布样本或分位数数量无效")?;
        let (values, probabilities) = if symmetrize {
            let median = quantile_sorted(&raw, 0.5);
            let absolute =
                sorted_finite(&raw.iter().map(|v| (v - median).abs()).collect::<Vec<_>>());
            let probs = linspace(2.max(count / 2));
            let quantiles: Vec<_> = probs
                .iter()
                .map(|p| quantile_sorted(&absolute, *p))
                .collect();
            let values = quantiles
                .iter()
                .rev()
                .map(|v| -v)
                .chain([0.0])
                .chain(quantiles.iter().copied())
                .collect::<Vec<_>>();
            let probabilities = probs
                .iter()
                .rev()
                .map(|p| 0.5 * (1.0 - p))
                .chain([0.5])
                .chain(probs.iter().map(|p| 0.5 + 0.5 * p))
                .collect::<Vec<_>>();
            (values, probabilities)
        } else {
            let n = count.min(raw.len());
            let probs = if n == 1 { vec![1.0] } else { linspace(n) };
            (
                probs.iter().map(|p| quantile_sorted(&raw, *p)).collect(),
                probs,
            )
        };
        let (values, cdf) = unique_grid(&values, &probabilities, false);
        Ok(Self {
            values,
            raw_count: raw.len(),
            cdf_probabilities: Some(cdf),
        })
    }

    pub fn survival(&self, threshold: f64) -> f64 {
        if let Some(cdf) = &self.cdf_probabilities {
            1.0 - interp(threshold, &self.values, cdf, 0.0, 1.0)
        } else {
            let right = self.values.partition_point(|v| *v <= threshold);
            let equal = (right - self.values.partition_point(|v| *v < threshold)) as f64 * 0.5;
            ((self.values.len() - right) as f64 + equal) / self.values.len() as f64
        }
    }

    pub fn validate(&self) -> Result<()> {
        ensure(
            self.raw_count > 0
                && !self.values.is_empty()
                && self.values.iter().all(|v| v.is_finite())
                && self.values.windows(2).all(|p| p[0] <= p[1]),
            "经验分布 values/raw_count 无效",
        )?;
        if let Some(cdf) = &self.cdf_probabilities {
            ensure(
                cdf.len() == self.values.len()
                    && cdf.iter().all(|v| v.is_finite() && (0.0..=1.0).contains(v))
                    && cdf.windows(2).all(|p| p[0] <= p[1]),
                "经验分布 CDF 无效",
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tie_tests {
    use super::*;
    #[test]
    fn split_exact_mass_and_continuous_cdf() {
        let d = EmpiricalDistribution::from_samples(&[-1., 0., 0., 1.]).unwrap();
        assert_eq!(d.survival(0.), 0.5);
        let c = EmpiricalDistribution {
            values: vec![-1., 0., 1.],
            raw_count: 4,
            cdf_probabilities: Some(vec![0., 0.5, 1.]),
        };
        assert_eq!(c.survival(0.), 0.5);
        let m = HarFhsPricingModel {
            min_horizon_seconds: 1,
            max_horizon_seconds: 300,
            distributions: vec![((0, 300), d)],
            eps: 0.,
        };
        let p = m.price_one(100., 100., 10., 1.).unwrap();
        assert_eq!(p.up_probability, 0.5);
        assert_eq!(p.down_probability, 0.5);
        assert_eq!(
            m.price_one(100., 100., 10., 0.).unwrap().up_probability,
            0.5
        );
    }
}

#[derive(Clone, Debug)]
pub struct HarFhsPrice {
    pub up_probability: f64,
    pub down_probability: f64,
    pub z_threshold: f64,
    pub z_bucket_left: usize,
    pub z_bucket_right: usize,
    pub z_sample_count: usize,
    pub z_raw_sample_count: usize,
}

#[derive(Clone, Debug)]
pub struct HarFhsPricingModel {
    pub min_horizon_seconds: usize,
    pub max_horizon_seconds: usize,
    pub distributions: Vec<((usize, usize), EmpiricalDistribution)>,
    pub eps: f64,
}

impl HarFhsPricingModel {
    pub fn validate(&self) -> Result<()> {
        ensure(
            self.min_horizon_seconds > 0
                && self.max_horizon_seconds >= self.min_horizon_seconds
                && !self.distributions.is_empty(),
            "HAR horizon/分布无效",
        )?;
        nonnegative_finite(self.eps, "eps")?;
        ensure(
            self.distributions.windows(2).all(|p| p[0].0.1 < p[1].0.1)
                && self.distributions.last().unwrap().0.1 >= self.max_horizon_seconds,
            "HAR 分桶必须递增且覆盖最大 horizon",
        )?;
        for ((left, right), distribution) in &self.distributions {
            ensure(left < right, "HAR bucket 边界无效")?;
            distribution.validate()?;
        }
        Ok(())
    }

    pub fn price_one(
        &self,
        spot: f64,
        strike: f64,
        horizon: f64,
        rv_mean: f64,
    ) -> Result<HarFhsPrice> {
        positive_finite(spot, "spot")?;
        positive_finite(strike, "strike")?;
        ensure(
            horizon.is_finite() && horizon > 0.0 && horizon <= self.max_horizon_seconds as f64,
            "HAR horizon 超范围",
        )?;
        nonnegative_finite(rv_mean, "rv_mean")?;
        let ((left, right), distribution) = self
            .distributions
            .iter()
            .find(|(bucket, _)| horizon <= bucket.1 as f64)
            .unwrap();
        let variance = rv_mean * horizon;
        ensure(variance.is_finite(), "HAR 总方差溢出")?;
        let (up, z) = if variance <= self.eps {
            (crate::engine::deterministic(spot, strike), f64::NAN)
        } else {
            let z = (strike / spot).ln() / variance.sqrt();
            (distribution.survival(z), z)
        };
        Ok(HarFhsPrice {
            up_probability: up,
            down_probability: 1.0 - up,
            z_threshold: z,
            z_bucket_left: *left,
            z_bucket_right: *right,
            z_sample_count: distribution.values.len(),
            z_raw_sample_count: distribution.raw_count,
        })
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct HarFhsMetadata {
    pub symbol: String,
    pub trained_until_ns: i64,
    pub model_version: String,
    pub min_horizon_seconds: usize,
    pub max_horizon_seconds: usize,
    pub z_buckets: Vec<(usize, usize)>,
}

#[derive(Clone, Debug)]
pub struct HarFhsArtifact {
    pub metadata: HarFhsMetadata,
    pub model: HarFhsPricingModel,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    artifact_type: String,
    schema_version: u32,
    #[serde(flatten)]
    metadata: HarFhsMetadata,
    eps: f64,
    distributions_file: String,
    distributions: Vec<Descriptor>,
}
#[derive(Serialize, Deserialize)]
struct Descriptor {
    left: usize,
    right: usize,
    raw_count: usize,
    values_key: String,
    cdf_probabilities_key: Option<String>,
}

impl HarFhsArtifact {
    pub fn validate(&self) -> Result<()> {
        self.model.validate()?;
        ensure(
            !self.metadata.symbol.trim().is_empty()
                && !self.metadata.model_version.trim().is_empty()
                && self.metadata.trained_until_ns >= 0,
            "HAR metadata 无效",
        )?;
        ensure(
            self.metadata.min_horizon_seconds == self.model.min_horizon_seconds
                && self.metadata.max_horizon_seconds == self.model.max_horizon_seconds
                && self.metadata.z_buckets.iter().copied().eq(self
                    .model
                    .distributions
                    .iter()
                    .map(|d| d.0)),
            "HAR metadata 与模型不一致",
        )
    }

    pub fn save(&self, directory: impl AsRef<Path>) -> Result<()> {
        self.validate()?;
        let directory = directory.as_ref();
        storage::create_artifact_dir(directory)?;
        let mut arrays =
            NpzWriter::new_compressed(storage::create_file(&directory.join("distributions.npz"))?);
        let mut descriptors = Vec::new();
        for (index, ((left, right), distribution)) in self.model.distributions.iter().enumerate() {
            let values_key = format!("bucket_{index}_values");
            arrays
                .add_array(&values_key, &Array1::from_vec(distribution.values.clone()))
                .map_err(|e| ModelError::external("写 HAR NPZ", e))?;
            let cdf_key = if let Some(cdf) = &distribution.cdf_probabilities {
                let key = format!("bucket_{index}_cdf_probabilities");
                arrays
                    .add_array(&key, &Array1::from_vec(cdf.clone()))
                    .map_err(|e| ModelError::external("写 HAR CDF", e))?;
                Some(key)
            } else {
                None
            };
            descriptors.push(Descriptor {
                left: *left,
                right: *right,
                raw_count: distribution.raw_count,
                values_key,
                cdf_probabilities_key: cdf_key,
            });
        }
        arrays
            .finish()
            .map_err(|e| ModelError::external("完成 HAR NPZ", e))?;
        storage::write_manifest(
            directory,
            &Manifest {
                artifact_type: "pm_models.har_fhs".into(),
                schema_version: 2,
                metadata: self.metadata.clone(),
                eps: self.model.eps,
                distributions_file: "distributions.npz".into(),
                distributions: descriptors,
            },
        )
    }

    pub fn load(directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref();
        let raw: serde_json::Value = storage::read_manifest(directory)?;
        ensure(
            raw["artifact_type"] == "pm_models.har_fhs" && raw["schema_version"] == 2,
            "仅支持 HAR-FHS JSON/NPZ schema v2；joblib v1 请重新构建",
        )?;
        let manifest: Manifest = serde_json::from_value(raw)?;
        ensure(
            manifest.distributions_file == "distributions.npz",
            "HAR distributions_file 无效",
        )?;
        let mut arrays = NpzReader::new(File::open(directory.join(&manifest.distributions_file))?)
            .map_err(|e| ModelError::external("读 HAR NPZ", e))?;
        let mut distributions = Vec::new();
        for d in manifest.distributions {
            let values: Array1<f64> = arrays
                .by_name(&d.values_key)
                .map_err(|e| ModelError::external("读 HAR values", e))?;
            let cdf = match d.cdf_probabilities_key {
                Some(key) => {
                    let cdf: Array1<f64> = arrays
                        .by_name(&key)
                        .map_err(|e| ModelError::external("读 HAR CDF", e))?;
                    Some(cdf.to_vec())
                }
                None => None,
            };
            distributions.push((
                (d.left, d.right),
                EmpiricalDistribution {
                    values: values.to_vec(),
                    raw_count: d.raw_count,
                    cdf_probabilities: cdf,
                },
            ));
        }
        let artifact = Self {
            model: HarFhsPricingModel {
                min_horizon_seconds: manifest.metadata.min_horizon_seconds,
                max_horizon_seconds: manifest.metadata.max_horizon_seconds,
                distributions,
                eps: manifest.eps,
            },
            metadata: manifest.metadata,
        };
        artifact.validate()?;
        Ok(artifact)
    }
}
