//! RV 版本差异集中在这里。自动读组与推理绑定使用相同的特征定义和列序。
use super::{Binding, Model};
use anyhow::{Context, Result, ensure};
use pm_contracts::factors::{FactorDefinition, FactorReadGroup, FrameBoundary, InputKey};
use pm_factors::profiles;
use pm_models::{
    count_mark_rv::{self, CountMarkManifest, CountMarkRvArtifact},
    lightgbm::LightGbm,
    rv::{RvArtifact, RvArtifactMetadata, RvManifest},
};
use std::{path::Path, sync::Arc};

pub(crate) fn is_count_mark(path: &Path) -> Result<bool> {
    let manifest = path.join("manifest.json");
    let bytes = std::fs::read(&manifest).with_context(|| format!("RV {}", manifest.display()))?;
    let value: serde_json::Value =
        serde_json::from_slice(&bytes).with_context(|| format!("RV {}", manifest.display()))?;
    Ok(value["artifact_type"] == count_mark_rv::ARTIFACT_TYPE)
}

pub(crate) fn read_rv_metadata(path: &Path) -> Result<RvArtifactMetadata> {
    if is_count_mark(path)? {
        Ok(CountMarkManifest::load(path)?.metadata)
    } else {
        Ok(RvArtifact::read_metadata(path)?)
    }
}

fn ordered(
    profile: Vec<FactorDefinition>,
    horizon: usize,
    names: &[String],
) -> Result<Vec<FactorDefinition>> {
    names
        .iter()
        .map(|name| {
            let id = format!("rv.h{horizon}.{name}");
            profile
                .iter()
                .find(|d| d.id == id)
                .cloned()
                .with_context(|| format!("unknown RV feature {id}"))
        })
        .collect()
}

fn v1(key: &InputKey, h: usize, jump: f64, names: &[String]) -> Result<Vec<FactorDefinition>> {
    ordered(profiles::rv_profile(key, h, jump)?, h, names)
}

fn v2(key: &InputKey, h: usize, m: &CountMarkManifest) -> Result<Vec<FactorDefinition>> {
    ordered(
        profiles::count_mark_profile(key, h, m.jump_threshold)?,
        h,
        &m.feature_names(),
    )
}

pub(super) fn definitions(path: &Path, key: &InputKey) -> Result<Vec<FactorDefinition>> {
    let mut definitions = Vec::new();
    if is_count_mark(path)? {
        let m = CountMarkManifest::load(path)?;
        for &h in &m.metadata.horizons {
            definitions.extend(v2(key, h, &m)?);
        }
    } else {
        for node in RvManifest::load(path)?.models {
            definitions.extend(v1(
                key,
                node.horizon_seconds,
                node.jump_threshold,
                &node.feature_names,
            )?);
        }
    }
    Ok(definitions)
}

pub(super) enum RvModel {
    V1(RvArtifact),
    V2(Box<CountMarkRvArtifact>),
}
impl RvModel {
    pub(super) fn load(path: &Path, api: &Arc<LightGbm>) -> Result<Self> {
        if is_count_mark(path)? {
            Ok(Self::V2(Box::new(CountMarkRvArtifact::load(path, api)?)))
        } else {
            Ok(Self::V1(RvArtifact::load(path, api)?))
        }
    }

    fn features(&self, key: &InputKey, horizon: usize) -> Result<Vec<FactorDefinition>> {
        match self {
            Self::V1(m) => {
                let node = m
                    .models
                    .iter()
                    .find(|m| m.horizon_seconds == horizon)
                    .context("missing RV horizon")?;
                v1(key, horizon, node.jump_threshold, &node.feature_names)
            }
            Self::V2(m) => v2(key, horizon, &m.manifest),
        }
    }

    pub(super) fn metadata(&self) -> &RvArtifactMetadata {
        match self {
            Self::V1(m) => &m.metadata,
            Self::V2(m) => &m.manifest.metadata,
        }
    }
    pub(super) fn predict_row(&self, horizon: usize, row: &[f64]) -> Result<(f64, f64)> {
        match self {
            Self::V1(m) => Ok(m
                .models
                .iter()
                .find(|m| m.horizon_seconds == horizon)
                .unwrap()
                .predict_row(row, m.metadata.rv_floor)?),
            Self::V2(m) => {
                let index = m
                    .manifest
                    .metadata
                    .horizons
                    .iter()
                    .position(|h| *h == horizon)
                    .unwrap();
                let value = m.predict_heads(index, row)?.variance;
                Ok((value, value))
            }
        }
    }
}

impl Binding {
    pub(super) fn bind_rv(
        &mut self,
        group: &FactorReadGroup,
        api: &Arc<LightGbm>,
        activity: bool,
    ) -> Result<Model> {
        ensure!(
            group.boundary == FrameBoundary::Bar,
            "RV requires a Bar group"
        );
        let path = &self.config.artifact;
        let model = RvModel::load(path, api)?;
        let symbol = model.metadata().symbol.to_ascii_uppercase();
        let instrument = if symbol.ends_with("USDT") {
            format!("{symbol}.BINANCE")
        } else {
            format!("{symbol}USDT.BINANCE")
        };
        let key = &group
            .members
            .first()
            .and_then(|d| d.inputs.first())
            .context("empty RV group")?
            .key;
        ensure!(key.instrument == instrument, "RV instrument mismatch");
        if activity {
            let expected = profiles::activity_profile(key)?;
            self.activity_column = Some(
                group
                    .members
                    .iter()
                    .position(|d| d == &expected)
                    .context("activity FHS requires the same Bar group's activity profile")?,
            );
        }
        for &h in &model.metadata().horizons {
            let expected = model.features(key, h)?;
            let indices: Option<Vec<_>> = expected
                .iter()
                .map(|e| group.members.iter().position(|d| d.id == e.id))
                .collect();
            if let Some(indices) = indices {
                ensure!(
                    indices.iter().map(|&i| &group.members[i]).eq(&expected),
                    "RV factor definition mismatch"
                );
                self.rv_columns.insert(h, indices);
            }
        }
        ensure!(!self.rv_columns.is_empty(), "no complete RV factor horizon");
        self.horizons = model.metadata().horizons.clone();
        let mut bytes = std::fs::read(path.join("manifest.json"))?;
        if let RvModel::V1(m) = &model {
            for node in &m.models {
                bytes.extend_from_slice(node.model.to_model_string()?.as_bytes());
            }
        }
        Ok(Model::Rv(model, pm_models::sha256(&bytes)))
    }
}
