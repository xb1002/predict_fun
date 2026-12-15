use crate::{
    Error, FactorDefinition, InputKind, InputRequirement, Result, Window, engine::Factor, ensure,
    store::DataView,
};
use pm_contracts::{CanonicalEvent, Validate};

const EPS: f64 = 1e-12;

#[derive(Clone, Copy)]
enum Formula {
    ActivityCount,
    LogVariance,
    Ratio,
    Momentum,
    Return,
    AbsReturn,
    Trend,
    Efficiency,
    Chop,
    JumpCount,
    JumpShare,
    Maximum,
    LogVolume,
    VolumeRatio,
}

pub(crate) fn supports(version: &str) -> bool {
    formula(version).is_some()
}

fn formula(version: &str) -> Option<Formula> {
    Some(match version {
        "activity_changes_60.v1" => Formula::ActivityCount,
        "rv_log.v1" => Formula::LogVariance,
        "rv_log_ratio.v1" => Formula::Ratio,
        "rv_momentum.v1" => Formula::Momentum,
        "rv_return.v1" => Formula::Return,
        "rv_abs_return.v1" => Formula::AbsReturn,
        "rv_trend_z.v1" => Formula::Trend,
        "rv_eff.v1" => Formula::Efficiency,
        "rv_chop.v1" => Formula::Chop,
        "rv_jump_count.v1" => Formula::JumpCount,
        "rv_jump_share.v1" => Formula::JumpShare,
        "rv_zmax.v1" => Formula::Maximum,
        "rv_log_volume.v1" => Formula::LogVolume,
        "rv_volume_ratio.v1" => Formula::VolumeRatio,
        _ => return None,
    })
}

pub(crate) fn integer(def: &FactorDefinition, name: &str) -> Result<usize> {
    let value = *def
        .parameters
        .get(name)
        .ok_or_else(|| Error(format!("missing factor parameter: {name}")))?;
    ensure(
        value.is_finite() && value >= 1.0 && value.fract() == 0.0 && value < usize::MAX as f64,
        "factor integer parameter must be positive and representable",
    )?;
    Ok(value as usize)
}

pub(crate) fn parameters(def: &FactorDefinition, names: &[&str]) -> Result<()> {
    ensure(
        def.parameters.len() == names.len()
            && names.iter().all(|name| def.parameters.contains_key(*name))
            && def.parameters.values().all(|value| value.is_finite()),
        "missing, unknown or non-finite factor parameter",
    )
}

pub(crate) fn build(def: &FactorDefinition) -> Result<Box<dyn Factor>> {
    def.validate()?;
    let kind = formula(&def.version).ok_or_else(|| Error("unknown RV formula".into()))?;
    let names: &[&str] = match kind {
        Formula::Ratio | Formula::VolumeRatio => &["w", "other"],
        Formula::Momentum => &["w", "lag"],
        Formula::JumpCount | Formula::JumpShare => &["w", "jump_threshold"],
        _ => &["w"],
    };
    parameters(def, names)?;
    let w = integer(def, "w")?;
    if matches!(kind, Formula::ActivityCount) {
        ensure(
            w == 60,
            "activity_changes_60 requires exactly 60 open intervals",
        )?;
    }
    let other = if names.contains(&"other") {
        integer(def, "other")?
    } else {
        w
    };
    let lag = if names.contains(&"lag") {
        integer(def, "lag")?
    } else {
        0
    };
    let threshold = def.parameters.get("jump_threshold").copied().unwrap_or(0.0);
    ensure(threshold >= 0.0, "jump threshold must be non-negative")?;
    let volume = matches!(kind, Formula::LogVolume | Formula::VolumeRatio);
    let rows = w
        .max(other)
        .checked_add(lag)
        .and_then(|n| n.checked_add(usize::from(!volume)))
        .ok_or_else(|| Error("RV history length overflow".into()))?;
    ensure(def.inputs.len() == 1, "RV requires exactly one Bar input")?;
    let input = &def.inputs[0];
    ensure(
        input.key.kind == InputKind::Bar
            && input.key.period_ns == Some(1_000_000_000)
            && input.window == Window::Rows(rows)
            && input.sampling.is_none(),
        "RV requires the exact contiguous one-second raw Bar window",
    )?;
    Ok(Box::new(RvFeature {
        input: input.clone(),
        kind,
        w,
        other,
        lag,
        threshold,
    }))
}

struct RvFeature {
    input: InputRequirement,
    kind: Formula,
    w: usize,
    other: usize,
    lag: usize,
    threshold: f64,
}

pub(crate) fn sum(values: impl IntoIterator<Item = f64>) -> f64 {
    let mut total = 0.0;
    let mut compensation = 0.0;
    for value in values {
        let corrected = value - compensation;
        let next = total + corrected;
        compensation = (next - total) - corrected;
        total = next;
    }
    total
}

impl Factor for RvFeature {
    fn consumes_inputs(&self) -> bool {
        false
    }
    fn compute(&mut self, view: DataView<'_>) -> Result<Option<f64>> {
        let window = view.window(&self.input);
        if !window.complete
            || window
                .records
                .windows(2)
                .any(|pair| pair[1].source_time_ns - pair[0].source_time_ns != 1_000_000_000)
        {
            return Ok(None);
        }
        let bars = window
            .records
            .iter()
            .map(|record| match &record.event {
                CanonicalEvent::Bar(bar) => Ok(bar),
                _ => Err(Error("RV input is not a Bar".into())),
            })
            .collect::<Result<Vec<_>>>()?;
        let last = bars.len() - 1;
        if matches!(self.kind, Formula::LogVolume | Formula::VolumeRatio) {
            let volume = |w| sum(bars[bars.len() - w..].iter().map(|bar| bar.volume));
            return Ok(Some(match self.kind {
                Formula::LogVolume => (volume(self.w) + EPS).ln(),
                _ => ((volume(self.w) + EPS) / (volume(self.other) + EPS)).ln(),
            }));
        }
        let logs: Vec<_> = bars.iter().map(|bar| bar.open_price.ln()).collect();
        let returns: Vec<_> = logs.windows(2).map(|pair| pair[1] - pair[0]).collect();
        let tail = |w, lag| &returns[returns.len() - lag - w..returns.len() - lag];
        let variance = |w, lag| sum(tail(w, lag).iter().map(|r| r * r)) / w as f64;
        let rv = variance(self.w, 0);
        let ret = logs[last] - logs[last - self.w];
        let value = match self.kind {
            Formula::ActivityCount => tail(self.w, 0).iter().filter(|r| **r != 0.0).count() as f64,
            Formula::LogVariance => (rv + EPS).ln(),
            Formula::Ratio => ((rv + EPS) / (variance(self.other, 0) + EPS)).ln(),
            Formula::Momentum => (rv + EPS).ln() - (variance(self.w, self.lag) + EPS).ln(),
            Formula::Return => ret,
            Formula::AbsReturn => ret.abs(),
            Formula::Trend => ret / (rv * self.w as f64 + EPS).sqrt(),
            Formula::Efficiency => ret.abs() / (sum(tail(self.w, 0).iter().map(|r| r.abs())) + EPS),
            Formula::Chop => ((rv * self.w as f64 + EPS) / (ret * ret + EPS)).ln(),
            Formula::JumpCount => tail(self.w, 0)
                .iter()
                .filter(|r| r.abs() > self.threshold)
                .count() as f64,
            Formula::JumpShare => {
                sum(tail(self.w, 0)
                    .iter()
                    .filter(|r| r.abs() > self.threshold)
                    .map(|r| r * r))
                    / (sum(tail(self.w, 0).iter().map(|r| r * r)) + EPS)
            }
            Formula::Maximum => {
                tail(self.w, 0).iter().map(|r| r.abs()).fold(0.0, f64::max) / (rv + EPS).sqrt()
            }
            Formula::LogVolume | Formula::VolumeRatio => unreachable!(),
        };
        Ok(Some(value))
    }

    fn reset(&mut self) {}
}
