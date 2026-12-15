//! 在编译行情需求之前补齐模型读组。显式组保持原有列和采样规则。
use super::{Binding, Model, ModelKind, RunConfig, width};
use crate::config::RuntimeConfig;
use anyhow::{Context, Result, ensure};
use pm_contracts::factors::{
    FactorDefinition, FactorReadGroup, FrameBoundary, InputKey, InputKind,
};
use pm_models::lightgbm::LightGbm;
use std::{collections::BTreeMap, sync::Arc};

impl RunConfig {
    fn default_group(&self, key: &InputKey) -> Result<FactorReadGroup> {
        let (boundary, members) = match self.kind {
            ModelKind::Rv => (FrameBoundary::Bar, width::definitions(&self.artifact, key)?),
        };
        Ok(FactorReadGroup {
            id: self.group.clone(),
            members,
            boundary,
            pending_capacity: 2,
        })
    }

    pub(super) fn read_group<'a>(
        &self,
        factors: &'a crate::factors::FactorConfig,
    ) -> Result<&'a FactorReadGroup> {
        factors
            .read_groups
            .iter()
            .find(|g| g.id == self.group)
            .with_context(|| {
                format!(
                    "unknown model read group {} for run {} (check {})",
                    self.group,
                    self.id,
                    self.artifact.join("manifest.json").display()
                )
            })
    }
}

impl Binding {
    pub(super) fn load(
        run: &RunConfig,
        group: &FactorReadGroup,
        api: &Arc<LightGbm>,
        rv_max_age_ms: u64,
        activity: bool,
    ) -> Result<(Self, Model)> {
        let mut b = Binding {
            config: run.clone(),
            rv_columns: BTreeMap::new(),
            factor_ids: group.members.iter().map(|d| d.id.clone()).collect(),
            horizons: Vec::new(),
            max_rv_age: (rv_max_age_ms * 1_000_000) as i64,
            activity_column: None,
        };
        let model = match run.kind {
            ModelKind::Rv => b.bind_rv(group, api, activity)?,
        };
        Ok((b, model))
    }
}

fn include(definitions: &mut Vec<FactorDefinition>, definition: &FactorDefinition) -> Result<()> {
    if let Some(existing) = definitions.iter().find(|d| d.id == definition.id) {
        ensure!(
            existing == definition,
            "factor definition mismatch: {}",
            definition.id
        );
    } else {
        definitions.push(definition.clone());
    }
    Ok(())
}

pub(crate) fn prepare_factor_inputs(config: &mut RuntimeConfig) -> Result<()> {
    let models = &config.factor_models;
    models.validate()?;
    let key = InputKey {
        source: "binance".into(),
        instrument: format!("{}USDT.BINANCE", config.symbol.to_ascii_uppercase()),
        kind: InputKind::Bar,
        period_ns: Some(1_000_000_000),
    };
    let factors = &mut config.factors;
    let selected = models.selected_rv()?;
    for run in selected.into_iter().chain(
        models
            .runs
            .iter()
            .filter(|r| Some(&r.id) != models.rv_run.as_ref()),
    ) {
        let activity =
            config.model_kind.requires_activity() && Some(&run.id) == models.rv_run.as_ref();
        let group = if let Some(g) = factors.read_groups.iter_mut().find(|g| g.id == run.group) {
            g
        } else {
            // 允许尚未安装工件时描述旧配置。启动时仍要求所有已声明的模型成功绑定。
            if !activity && !run.artifact.join("manifest.json").is_file() {
                continue;
            }
            let group = run
                .default_group(&key)
                .with_context(|| format!("model run {}: {}", run.id, run.artifact.display()))?;
            factors.read_groups.push(group);
            factors.read_groups.last_mut().unwrap()
        };
        if activity {
            include(
                &mut group.members,
                &pm_factors::profiles::activity_profile(&key)?,
            )?;
        }
        for member in &group.members {
            include(&mut factors.definitions, member)?;
        }
    }
    Ok(())
}
