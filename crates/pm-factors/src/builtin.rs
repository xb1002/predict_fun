use crate::{
    engine::{Factor, FactorState, Repair},
    store::DataView,
    *,
};
use pm_contracts::{CanonicalEvent, OrderSide};

pub fn build(def: &FactorDefinition) -> Result<Box<dyn Factor>> {
    if def.version == "count_mark.v1" {
        return crate::count_mark::build(def, Default::default());
    }
    if crate::rv::supports(&def.version) {
        return crate::rv::build(def);
    }
    let input = def
        .inputs
        .first()
        .ok_or_else(|| Error("missing factor input".into()))?
        .clone();
    let names: &[&str] = match def.version.as_str() {
        "obi_l1.v1" => &[],
        "trade_delta.v1" => &[],
        "obi_ema_100ms.v1" => &["half_life_ns"],
        "rv_w.v1" => &["w"],
        _ => {
            return Err(Error(format!(
                "unknown factor formula version: {}",
                def.version
            )));
        }
    };
    ensure(
        def.parameters.keys().all(|k| names.contains(&k.as_str())),
        "unknown factor parameter",
    )?;
    match def.version.as_str() {
        "obi_l1.v1" => {
            ensure(
                input.key.kind == InputKind::Bbo && input.require_sizes,
                "OBI requires BBO quantities",
            )?;
            Ok(Box::new(Obi {
                input: input.key,
                max_age: def.max_age_ns,
            }))
        }
        "trade_delta.v1" => {
            ensure(
                input.key.kind == InputKind::Trade && !matches!(input.window, Window::Latest),
                "trade delta requires a trade history window",
            )?;
            Ok(Box::new(TradeDelta {
                input,
                active: Default::default(),
                sum: 0.0,
                compensation: 0.0,
            }))
        }
        "obi_ema_100ms.v1" => {
            ensure(
                matches!(
                    def.compute,
                    ComputeMode::Interval {
                        interval_ns: 100_000_000,
                        ..
                    }
                ),
                "EMA requires a 100ms server grid",
            )?;
            ensure(
                input.key.kind == InputKind::Bbo && input.require_sizes,
                "EMA requires BBO quantities",
            )?;
            let half_life = *def
                .parameters
                .get("half_life_ns")
                .ok_or_else(|| Error("missing EMA half life".into()))?;
            ensure(half_life > 0.0, "EMA half life must be positive")?;
            Ok(Box::new(ObiEma {
                input: input.key,
                alpha: 1.0 - (-std::f64::consts::LN_2 * 100_000_000.0 / half_life).exp(),
                warmup: def.warmup_ns,
                max_age: def.max_age_ns,
                value: None,
                start: None,
            }))
        }
        "rv_w.v1" => {
            let w = *def
                .parameters
                .get("w")
                .ok_or_else(|| Error("missing RV window".into()))?;
            ensure(
                w >= 1.0 && w.fract() == 0.0 && w < usize::MAX as f64,
                "RV w must be a positive integer",
            )?;
            ensure(
                input.key.kind == InputKind::Bar
                    && input.key.period_ns == Some(1_000_000_000)
                    && input.window == Window::Rows(w as usize + 1),
                "RV requires w+1 one-second closed bars",
            )?;
            Ok(Box::new(Rv {
                input,
                w: w as usize,
            }))
        }
        _ => unreachable!(),
    }
}
pub fn implementations(plan: &CompiledPlan) -> Result<Vec<Box<dyn Factor>>> {
    let mut caches = std::collections::BTreeMap::<_, crate::count_mark::SharedCache>::new();
    plan.definitions
        .iter()
        .map(|def| {
            if def.version != "count_mark.v1" {
                return build(def);
            }
            let input = def
                .inputs
                .first()
                .ok_or_else(|| Error("missing count/mark input".into()))?;
            let jump = def
                .parameters
                .get("jump_threshold")
                .ok_or_else(|| Error("missing jump threshold".into()))?;
            let cache = caches
                .entry((input.key.clone(), jump.to_bits()))
                .or_default()
                .clone();
            crate::count_mark::build(def, cache)
        })
        .collect()
}
pub fn obi(record: &FactorRecord) -> Option<f64> {
    let (bid, ask) = (record.bid_size?, record.ask_size?);
    let sum = bid + ask;
    (sum > 0.0 && sum.is_finite()).then_some((bid - ask) / sum)
}
struct Obi {
    input: InputKey,
    max_age: i64,
}
impl Factor for Obi {
    fn compute(&mut self, view: DataView<'_>) -> Result<Option<f64>> {
        Ok(view
            .latest(&self.input)
            .filter(|r| view.as_of - r.source_time_ns <= self.max_age)
            .and_then(obi))
    }
    fn reset(&mut self) {}
}
struct TradeDelta {
    input: InputRequirement,
    active: std::collections::VecDeque<(i64, f64)>,
    sum: f64,
    compensation: f64,
}
impl TradeDelta {
    fn add(&mut self, value: f64) {
        let term = value - self.compensation;
        let next = self.sum + term;
        self.compensation = (next - self.sum) - term;
        self.sum = next;
    }
}
impl Factor for TradeDelta {
    fn consume(&mut self, record: &FactorRecord, view: DataView<'_>) -> Result<()> {
        if record.key != self.input.key {
            return Ok(());
        }
        if matches!(self.input.window,Window::Time(ns) if record.source_time_ns<=view.as_of.saturating_sub(ns))
        {
            return Ok(());
        }
        let CanonicalEvent::Trade(t) = &record.event else {
            return Err(Error("trade delta received a non-Trade".into()));
        };
        let value = if t.aggressor_side == OrderSide::Buy {
            t.quantity
        } else {
            -t.quantity
        };
        self.active.push_back((record.source_time_ns, value));
        self.add(value);
        if let Window::Rows(n) = self.input.window {
            while self.active.len() > n {
                let (_, value) = self.active.pop_front().unwrap();
                self.add(-value);
            }
        }
        Ok(())
    }
    fn compute(&mut self, view: DataView<'_>) -> Result<Option<f64>> {
        if let Window::Time(ns) = self.input.window {
            while self
                .active
                .front()
                .is_some_and(|(time, _)| *time <= view.as_of.saturating_sub(ns))
            {
                let (_, value) = self.active.pop_front().unwrap();
                self.add(-value);
            }
        }
        if self.active.is_empty() {
            self.sum = 0.0;
            self.compensation = 0.0;
        }
        Ok(view.is_complete(&self.input).then_some(self.sum))
    }
    fn reset(&mut self) {
        self.active.clear();
        self.sum = 0.0;
        self.compensation = 0.0;
    }
    fn repair(&mut self, _: i64, _: DataView<'_>) -> Result<Repair> {
        self.reset();
        Ok(Repair::Recompute)
    }
}
struct ObiEma {
    input: InputKey,
    alpha: f64,
    warmup: i64,
    max_age: i64,
    value: Option<f64>,
    start: Option<i64>,
}
impl Factor for ObiEma {
    fn warmed_up(&self, as_of: i64) -> bool {
        self.start
            .is_some_and(|start| as_of.saturating_sub(start) >= self.warmup)
    }
    fn compute(&mut self, view: DataView<'_>) -> Result<Option<f64>> {
        let value = view
            .latest(&self.input)
            .filter(|r| view.as_of - r.source_time_ns <= self.max_age)
            .and_then(obi);
        let Some(value) = value else {
            self.reset();
            return Ok(None);
        };
        let start = *self.start.get_or_insert(view.as_of);
        let ema = self
            .value
            .map_or(value, |old| old + self.alpha * (value - old));
        self.value = Some(ema);
        Ok((view.as_of.saturating_sub(start) >= self.warmup).then_some(ema))
    }
    fn reset(&mut self) {
        self.value = None;
        self.start = None;
    }
    fn repair(&mut self, _: i64, _: DataView<'_>) -> Result<Repair> {
        Ok(Repair::Replay)
    }
    fn checkpoint(&self) -> Option<FactorState> {
        Some(FactorState {
            values: self.value.into_iter().collect(),
            time: self.start,
        })
    }
    fn restore(&mut self, state: &FactorState) -> Result<()> {
        self.value = state.values.first().copied();
        self.start = state.time;
        Ok(())
    }
}
struct Rv {
    input: InputRequirement,
    w: usize,
}
impl Factor for Rv {
    fn consumes_inputs(&self) -> bool {
        false
    }
    fn compute(&mut self, view: DataView<'_>) -> Result<Option<f64>> {
        let window = view.window(&self.input);
        if !window.complete {
            return Ok(None);
        }
        let mut sum = 0.0;
        let mut compensation = 0.0;
        for pair in window.records.windows(2) {
            if pair[1].source_time_ns - pair[0].source_time_ns != 1_000_000_000 {
                return Ok(None);
            }
            let (CanonicalEvent::Bar(a), CanonicalEvent::Bar(b)) = (&pair[0].event, &pair[1].event)
            else {
                return Err(Error("RV input is not a Bar".into()));
            };
            let ret = b.open_price.ln() - a.open_price.ln();
            let term = ret * ret - compensation;
            let next = sum + term;
            compensation = (next - sum) - term;
            sum = next;
        }
        Ok(Some(sum / self.w as f64))
    }
    fn reset(&mut self) {}
}
