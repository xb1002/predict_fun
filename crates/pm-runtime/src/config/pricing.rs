//! 定价模型选项。策略、数据源、动态库和交易权限由运行实例持有。
use super::RuntimeConfig;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ModelKind {
    HarFhs,
    ActivityFhs,
}

impl ModelKind {
    pub(crate) fn requires_activity(self) -> bool {
        matches!(self, Self::ActivityFhs)
    }
}

const FIELDS: &[&str] = &[
    "pricingArtifact",
    "modelKind",
    "fhsCalibration",
    "pricingAdjustments",
    "rvArtifact",
    "factorModels",
];

pub(super) fn read(raw: &mut Value, base: &Path) -> Result<PathBuf> {
    let root = raw.as_object_mut().context("实时配置必须为对象")?;
    let base = if let Some(file) = root.remove("pricingConfig") {
        let path = base.join(file.as_str().context("pricingConfig 必须是路径")?);
        let path = path
            .canonicalize()
            .with_context(|| format!("pricingConfig {}", path.display()))?;
        let fields: serde_json::Map<String, Value> = serde_json::from_slice(&std::fs::read(&path)?)
            .with_context(|| format!("解析 pricingConfig {} 失败", path.display()))?;
        for key in FIELDS {
            ensure!(
                !root.contains_key(*key),
                "使用 pricingConfig 时请把 {key} 放在定价文件中"
            );
        }
        for (key, value) in fields {
            ensure!(
                FIELDS.contains(&key.as_str()),
                "pricingConfig 不允许字段 {key}"
            );
            root.insert(key, value);
        }
        path.parent().context("定价文件缺少父目录")?.to_owned()
    } else {
        base.to_owned()
    };
    let artifact = raw["pricingArtifact"]
        .as_str()
        .filter(|p| !p.is_empty())
        .context("pricingArtifact 必须是非空路径")?;
    if raw.get("modelKind").is_none_or(|v| v.is_null()) {
        let manifest = base.join(artifact).join("manifest.json");
        let kind = if manifest.is_file() {
            let value: Value = serde_json::from_slice(&std::fs::read(&manifest)?)
                .with_context(|| format!("形状工件清单 {}", manifest.display()))?;
            if value["artifact_type"] == "pm_models.activity_fhs" {
                "activity_fhs"
            } else {
                "har_fhs"
            }
        } else {
            "har_fhs"
        };
        raw["modelKind"] = serde_json::json!(kind);
    }
    Ok(base)
}

impl RuntimeConfig {
    pub(super) fn resolve_pricing(&mut self, base: &Path) -> Result<()> {
        self.pricing_artifact = base.join(&self.pricing_artifact);
        if let Some(width) = &mut self.pricing_adjustments.dynamic_width
            && width.enabled
            && !width.reference.as_os_str().is_empty()
        {
            width.reference = base.join(&width.reference);
        }
        for run in &mut self.factor_models.runs {
            ensure!(
                !run.artifact.as_os_str().is_empty(),
                "模型 {} 缺少 artifact",
                run.id
            );
            run.artifact = base.join(&run.artifact);
        }
        self.rv_artifact = if let Some(run) = self.factor_models.selected_rv()? {
            run.artifact.clone()
        } else {
            ensure!(
                !self.rv_artifact.as_os_str().is_empty(),
                "legacy RV 必须配置 rvArtifact"
            );
            base.join(&self.rv_artifact)
        };
        crate::factor_models::prepare_factor_inputs(self)
    }

    pub(crate) fn validate_pricing(&self) -> Result<()> {
        self.snapshot.validate()?;
        self.pricing_adjustments.validate()?;
        ensure!(
            self.pricing_adjustments.disabled() || self.model_kind == ModelKind::ActivityFhs,
            "pricingAdjustments requires activity_fhs"
        );
        self.model_runtime.validate()?;
        self.factors.compile()?;
        self.factor_models.validate()?;
        ensure!(
            self.model_kind == ModelKind::ActivityFhs || self.fhs_calibration.is_none(),
            "fhsCalibration requires activity_fhs"
        );
        if self.model_kind.requires_activity() {
            ensure!(
                self.factor_models.rv_mode == crate::factor_models::RvMode::Factor
                    && self.snapshot.pricing_horizon_lag_ms == 0,
                "activity_fhs requires factor RV and unshifted terminal settlement"
            );
        }
        Ok(())
    }
}
