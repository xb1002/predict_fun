use crate::adjustments::MarketAdjustments;
use crate::config::{ModelKind, RuntimeConfig};
use crate::factor_models::{PricingModels, width};
use crate::pricing_sources::PricingAssembly;
use anyhow::{Context, Result, ensure};
use pm_contracts::{MarketSnapshot, PricingResult};
use pm_models::{
    activity_fhs::ActivityFhsArtifact,
    engine::{PricingArtifact, PricingEngine},
    har_fhs::HarFhsArtifact,
    lightgbm::LightGbm,
    rv::{FastRvRuntime, RvArtifact},
};
use pm_nautilus::snapshot::SnapshotAssembler;

pub fn load(config: &RuntimeConfig) -> Result<PricingEngine> {
    Ok(load_with_sources(config)?.0)
}

pub(crate) fn load_with_sources(
    config: &RuntimeConfig,
) -> Result<(PricingEngine, PricingAssembly)> {
    let rv_runtime = load_rv(config)?;
    let artifact = load_shape(config)
        .with_context(|| format!("加载形状工件 {}", config.pricing_artifact.display()))?;
    if let PricingArtifact::Activity(shape) = &artifact {
        ensure!(
            shape.manifest.shape_rv_version == rv_runtime.metadata().model_version,
            "Activity-FHS requires RV {}, got {}",
            shape.manifest.shape_rv_version,
            rv_runtime.metadata().model_version
        );
        ensure!(
            width::is_count_mark(&config.rv_artifact)?,
            "Activity-FHS requires Count/Mark RV"
        );
    }
    let sources = PricingAssembly::for_runtime(config);
    let engine = PricingEngine::new(rv_runtime, artifact);

    Ok((engine, sources))
}

fn load_shape(config: &RuntimeConfig) -> Result<PricingArtifact> {
    Ok(match config.model_kind {
        ModelKind::HarFhs => {
            let a = HarFhsArtifact::load(&config.pricing_artifact)?;
            ensure!(
                a.metadata.symbol.eq_ignore_ascii_case(&config.symbol),
                "HAR 模型币种不匹配"
            );
            PricingArtifact::Har(a)
        }
        ModelKind::ActivityFhs => {
            config.validate_pricing()?;
            let mut a = ActivityFhsArtifact::load(&config.pricing_artifact)?;
            ensure!(
                symbol_matches(&a.manifest.symbol, &config.symbol),
                "FHS 模型币种不匹配"
            );
            a.calibration = config.fhs_calibration.unwrap_or_default();
            PricingArtifact::Activity(Box::new(a))
        }
    })
}

pub(crate) fn load_rv(config: &RuntimeConfig) -> Result<FastRvRuntime> {
    if let Some(run) = config.factor_models.selected_rv()? {
        config.factor_models.validate()?;
        let metadata = width::read_rv_metadata(&run.artifact)?;
        ensure!(
            symbol_matches(&metadata.symbol, &config.symbol),
            "RV 模型币种不匹配"
        );
        return Ok(FastRvRuntime::prediction_cache(
            metadata,
            (config.model_runtime.rv_max_age_ms * 1_000_000) as i64,
        )?);
    }
    ensure!(
        !width::is_count_mark(&config.rv_artifact)?,
        "RV V2 requires factor mode"
    );
    let api = match &config.lightgbm_library {
        Some(path) => LightGbm::load(path)?,
        None => LightGbm::from_env()?,
    };
    let artifact = RvArtifact::load(&config.rv_artifact, &api)?;
    ensure!(
        artifact
            .metadata
            .symbol
            .eq_ignore_ascii_case(&config.symbol),
        "RV 模型币种不匹配"
    );
    Ok(FastRvRuntime::new(
        artifact,
        (config.model_runtime.rv_max_age_ms * 1_000_000) as i64,
    )?)
}

pub(crate) fn symbol_matches(artifact: &str, symbol: &str) -> bool {
    artifact.eq_ignore_ascii_case(symbol) || artifact.eq_ignore_ascii_case(&format!("{symbol}USDT"))
}

/// 记录实际参与定价的版本和绑定，供回放定位同一组模型。
pub(crate) fn record_models(
    record: &mut serde_json::Value,
    config: &RuntimeConfig,
    pricing: &PricingEngine,
) -> Result<()> {
    use serde_json::to_value;

    record["model_kind"] = to_value(config.model_kind)?;
    record["rv_model_version"] = to_value(&pricing.rv_runtime.metadata().model_version)?;
    record["pricing_model_version"] = to_value(pricing.pricing_artifact.model_version())?;
    record["rv_artifact"] = to_value(&config.rv_artifact)?;
    record["pricing_artifact"] = to_value(&config.pricing_artifact)?;
    record["factor_models"] = to_value(&config.factor_models)?;
    if let PricingArtifact::Activity(a) = &pricing.pricing_artifact {
        record["fhs_manifest"] = to_value(&a.manifest)?;
        record["fhs_calibration"] = to_value(a.calibration)?;
    }
    Ok(())
}

#[expect(
    clippy::large_enum_variant,
    reason = "热路径上按值返回结果，避免每次定价都分配内存"
)]
pub(crate) enum SnapshotPrice {
    Ready(PricingResult),
    Unavailable(&'static str),
}

pub(crate) struct Tick {
    pub now: i64,
    pub refresh: bool,
    pub market_trigger: bool,
}

/// 行情循环提供刷新时机。模型按快照时间取值，按当前时间报告不可用原因。
pub(crate) fn price_on_tick(
    pricing: &mut PricingEngine,
    models: Option<&PricingModels>,
    snapshots: &SnapshotAssembler,
    snapshot: &MarketSnapshot,
    adjustments: Option<&mut MarketAdjustments>,
    Tick {
        now,
        refresh,
        market_trigger,
    }: Tick,
) -> Result<SnapshotPrice> {
    use SnapshotPrice::{Ready, Unavailable};
    if refresh && models.is_none_or(|m| m.rv_run.is_none()) {
        pricing.update_prediction(pricing.prediction_horizon_seconds(snapshot))?;
    }
    let mut frame = if let Some(models) = models {
        models.request_rv(
            &snapshots.instruments.context,
            pricing.prediction_horizon_seconds(snapshot),
        )?;
        if !models.prepare(pricing, snapshot)? {
            return Ok(Unavailable(
                models
                    .unavailable_reason(now)
                    .unwrap_or("model_not_ready_or_stale"),
            ));
        }
        let Some(frame) = models.try_frame(pricing, snapshot)? else {
            return Ok(Unavailable(
                models
                    .unavailable_reason(now)
                    .unwrap_or("factor_model_input_unavailable"),
            ));
        };
        frame
    } else if pricing.can_price_snapshot(snapshot) {
        pricing.price_frame(snapshot)?
    } else {
        return Ok(Unavailable("model_not_ready_or_stale"));
    };
    // RV 发布代次校验通过后才推进本场状态，交给 Maker 缓存的已经是最终价。
    if let Some(state) = adjustments {
        state.apply(
            &pricing.pricing_artifact,
            &mut frame,
            snapshot,
            snapshots.price_stream(),
            market_trigger,
        )?;
    }
    Ok(Ready(frame.result))
}
