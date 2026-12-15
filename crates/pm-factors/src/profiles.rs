use crate::{
    ComputeMode, Error, FactorDefinition, InputKey, InputKind, InputRequirement, Result, Window,
    ensure,
};
use std::collections::BTreeMap;

const SECOND: i64 = 1_000_000_000;
const GRID: i64 = SECOND / 10;

pub fn activity_profile(bar: &InputKey) -> Result<FactorDefinition> {
    ensure(
        bar.kind == InputKind::Bar && bar.period_ns == Some(SECOND),
        "activity requires one-second bars",
    )?;
    let input = InputRequirement {
        key: bar.clone(),
        window: Window::Rows(61),
        sampling: None,
        depth: 0,
        require_sizes: false,
    };
    let mut def = definition(
        "activity.open_changes_60".into(),
        "activity_changes_60.v1",
        input,
        &[("w", 60.)],
    );
    def.compute = ComputeMode::Tick;
    def.max_age_ns = 3 * SECOND;
    Ok(def)
}

pub fn count_mark_profile(
    bar: &InputKey,
    horizon: usize,
    jump_threshold: f64,
) -> Result<Vec<FactorDefinition>> {
    ensure(
        bar.kind == InputKind::Bar
            && bar.period_ns == Some(SECOND)
            && crate::count_mark::NODES.contains(&horizon)
            && jump_threshold.is_finite()
            && jump_threshold >= 0.,
        "invalid count/mark profile",
    )?;
    let mut defs = Vec::new();
    for (column, (head, name)) in crate::count_mark::COUNT_FEATURES
        .iter()
        .map(|n| ("count", n))
        .chain(crate::count_mark::MARK_FEATURES.iter().map(|n| ("mark", n)))
        .enumerate()
    {
        let input = InputRequirement {
            key: bar.clone(),
            window: Window::Rows(3601),
            sampling: None,
            depth: 0,
            require_sizes: false,
        };
        let mut def = definition(
            format!("rv.h{horizon}.{head}.{name}"),
            "count_mark.v1",
            input,
            &[
                ("column", column as f64),
                ("horizon", horizon as f64),
                ("jump_threshold", jump_threshold),
            ],
        );
        def.compute = ComputeMode::Tick;
        def.max_age_ns = 3 * SECOND;
        defs.push(def);
    }
    Ok(defs)
}

fn definition(
    id: String,
    version: &str,
    input: InputRequirement,
    parameters: &[(&str, f64)],
) -> FactorDefinition {
    FactorDefinition {
        id,
        version: version.into(),
        parameters: parameters
            .iter()
            .map(|(name, value)| ((*name).into(), *value))
            .collect(),
        compute: ComputeMode::Interval {
            interval_ns: GRID,
            phase_ns: 0,
            clock_input: input.key.clone(),
        },
        inputs: vec![input],
        warmup_ns: 0,
        repair_horizon_ns: 60 * SECOND,
        max_age_ns: SECOND,
    }
}

/// 只展开静态定义；每个输出独立计算，不引入因子之间的依赖。
pub fn rv_profile(
    bar: &InputKey,
    horizon: usize,
    jump_threshold: f64,
) -> Result<Vec<FactorDefinition>> {
    ensure(
        bar.kind == InputKind::Bar
            && bar.period_ns == Some(SECOND)
            && horizon > 0
            && horizon < usize::MAX
            && (horizon as f64) as usize == horizon
            && jump_threshold.is_finite()
            && jump_threshold >= 0.0,
        "RV profile requires one-second Bars, a positive horizon and a frozen jump threshold",
    )?;
    let mut result = BTreeMap::new();
    let mut put = |name: String, version: &str, parameters: &[(&str, f64)], rows: usize| {
        let input = InputRequirement {
            key: bar.clone(),
            window: Window::Rows(rows),
            sampling: None,
            depth: 0,
            require_sizes: false,
        };
        let mut def = definition(format!("rv.h{horizon}.{name}"), version, input, parameters);
        def.compute = ComputeMode::Tick;
        def.max_age_ns = 3 * SECOND;
        result.insert(name, def);
    };
    let mut windows = vec![10, 30, 60, 120, 180, 240, 300, 900, 1800, 3600];
    if !windows.contains(&horizon) {
        windows.push(horizon);
    }
    for w in windows {
        let rows = w
            .checked_add(1)
            .ok_or_else(|| Error("RV window overflow".into()))?;
        put(format!("rv_{w}"), "rv_w.v1", &[("w", w as f64)], rows);
        put(format!("log_rv_{w}"), "rv_log.v1", &[("w", w as f64)], rows);
    }
    for (left, right) in [
        (10, 60),
        (30, 120),
        (60, 300),
        (120, 300),
        (180, 300),
        (240, 300),
        (300, 900),
        (300, 3600),
        (60, 3600),
    ]
    .into_iter()
    .chain([(horizon, 300), (horizon, 3600)])
    {
        let rows = left
            .max(right)
            .checked_add(1)
            .ok_or_else(|| Error("RV window overflow".into()))?;
        put(
            format!("log_rv_ratio_{left}_{right}"),
            "rv_log_ratio.v1",
            &[("w", left as f64), ("other", right as f64)],
            rows,
        );
    }
    for (w, lag) in [
        (60, 30),
        (60, 60),
        (120, 30),
        (120, 60),
        (300, 60),
        (300, 120),
    ] {
        put(
            format!("dlog_rv_{w}_lag{lag}"),
            "rv_momentum.v1",
            &[("w", w as f64), ("lag", lag as f64)],
            w + lag + 1,
        );
    }
    for w in [60, 120, 300] {
        for (prefix, version) in [
            ("ret", "rv_return.v1"),
            ("abs_ret", "rv_abs_return.v1"),
            ("trend_z", "rv_trend_z.v1"),
            ("eff", "rv_eff.v1"),
            ("chop", "rv_chop.v1"),
            ("jump_count", "rv_jump_count.v1"),
            ("jump_share", "rv_jump_share.v1"),
            ("zmax", "rv_zmax.v1"),
        ] {
            let mut parameters = vec![("w", w as f64)];
            if matches!(prefix, "jump_count" | "jump_share") {
                parameters.push(("jump_threshold", jump_threshold));
            }
            put(format!("{prefix}_{w}"), version, &parameters, w + 1);
        }
    }
    for w in [60, 300, 900] {
        put(
            format!("log_volume_{w}"),
            "rv_log_volume.v1",
            &[("w", w as f64)],
            w,
        );
    }
    for (left, right) in [(60, 300), (300, 900)] {
        put(
            format!("volume_ratio_{left}_{right}"),
            "rv_volume_ratio.v1",
            &[("w", left as f64), ("other", right as f64)],
            left.max(right),
        );
    }
    Ok(result.into_values().collect())
}
