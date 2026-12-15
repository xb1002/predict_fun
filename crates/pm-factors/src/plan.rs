use crate::*;
use pm_contracts::Validate;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug)]
pub struct InputCapability {
    pub server_time: bool,
    pub sizes: bool,
    pub depth: usize,
}

#[derive(Clone, Debug, Default)]
pub struct Retention {
    pub duration_ns: i64,
    pub rows: usize,
    pub depth: usize,
    pub require_sizes: bool,
}

#[derive(Clone, Debug, Default)]
pub struct CompiledPlan {
    pub definitions: Vec<FactorDefinition>,
    pub read_groups: Vec<CompiledReadGroup>,
    pub retention: BTreeMap<InputKey, Retention>,
    pub dependents: BTreeMap<InputKey, Vec<usize>>,
}

#[derive(Clone, Debug)]
pub struct CompiledReadGroup {
    pub definition: FactorReadGroup,
    pub members: Vec<usize>,
}

impl CompiledPlan {
    pub fn with_read_groups(mut self, groups: Vec<FactorReadGroup>) -> Result<Self> {
        let mut ids = BTreeSet::new();
        let mut compiled = Vec::with_capacity(groups.len());
        for group in groups {
            ensure(
                !group.id.is_empty() && ids.insert(group.id.clone()),
                "empty or duplicate read group",
            )?;
            ensure(
                !group.members.is_empty() && group.pending_capacity > 0,
                "read group requires members and finite capacity",
            )?;
            let mut members = Vec::with_capacity(group.members.len());
            let mut unique = BTreeSet::new();
            for member in &group.members {
                let index = self
                    .definitions
                    .iter()
                    .position(|d| d.id == member.id)
                    .ok_or_else(|| {
                        Error(format!("group {}: unknown factor {}", group.id, member.id))
                    })?;
                ensure(
                    unique.insert(index),
                    &format!("group {}: duplicate factor {}", group.id, member.id),
                )?;
                ensure(
                    &self.definitions[index] == member,
                    &format!(
                        "group {}: factor definition mismatch: {}",
                        group.id, member.id
                    ),
                )?;
                let compatible = match (group.boundary, &group.members[0].compute, &member.compute)
                {
                    (
                        FrameBoundary::Interval,
                        ComputeMode::Interval {
                            interval_ns: a,
                            phase_ns: b,
                            ..
                        },
                        ComputeMode::Interval {
                            interval_ns: c,
                            phase_ns: d,
                            ..
                        },
                    ) => a == c && b == d,
                    (FrameBoundary::Bar, ComputeMode::Tick, ComputeMode::Tick) => {
                        let first = &group.members[0].inputs;
                        first.len() == 1
                            && member.inputs.len() == 1
                            && first[0].key.kind == InputKind::Bar
                            && first[0].key == member.inputs[0].key
                    }
                    _ => false,
                };
                ensure(
                    compatible,
                    &format!(
                        "group {}: incompatible boundary for {}",
                        group.id, member.id
                    ),
                )?;
                members.push(index);
            }
            compiled.push(CompiledReadGroup {
                definition: group,
                members,
            });
        }
        self.read_groups = compiled;
        Ok(self)
    }
    pub fn compile(
        definitions: Vec<FactorDefinition>,
        capabilities: &BTreeMap<InputKey, InputCapability>,
    ) -> Result<Self> {
        let mut plan = Self {
            definitions,
            ..Self::default()
        };
        let mut ids = BTreeSet::new();
        for (index, d) in plan.definitions.iter().enumerate() {
            d.validate()?;
            ensure(ids.insert(d.id.clone()), "duplicate factor identity")?;
            let mut keys = BTreeSet::new();
            for input in &d.inputs {
                let c = capabilities
                    .get(&input.key)
                    .ok_or_else(|| Error(format!("missing input capability: {:?}", input.key)))?;
                ensure(c.server_time, "input does not have trusted server time")?;
                ensure(
                    !input.require_sizes || c.sizes,
                    "input does not provide required quantities",
                )?;
                ensure(c.depth >= input.depth, "input depth is insufficient")?;
                let r = plan.retention.entry(input.key.clone()).or_default();
                r.duration_ns = r.duration_ns.max(d.repair_horizon_ns).max(d.warmup_ns);
                r.depth = r.depth.max(input.depth);
                r.require_sizes |= input.require_sizes;
                match input.window {
                    Window::Time(ns) => r.duration_ns = r.duration_ns.max(ns),
                    Window::Rows(n) => {
                        if let Some(s) = &input.sampling {
                            let ns = i64::try_from(n)
                                .ok()
                                .and_then(|n| n.checked_mul(s.interval_ns))
                                .ok_or_else(|| Error("sampling retention overflow".into()))?;
                            r.duration_ns = r.duration_ns.max(ns.saturating_add(s.max_age_ns));
                        } else {
                            r.rows = r.rows.max(n);
                        }
                    }
                    Window::Latest => r.rows = r.rows.max(1),
                }
                if keys.insert(input.key.clone()) {
                    plan.dependents
                        .entry(input.key.clone())
                        .or_default()
                        .push(index);
                }
            }
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (FactorDefinition, BTreeMap<InputKey, InputCapability>) {
        let key = InputKey {
            source: "test".into(),
            instrument: "BTC".into(),
            kind: InputKind::Bbo,
            period_ns: None,
        };
        let def = FactorDefinition {
            id: "obi".into(),
            version: "v1".into(),
            parameters: BTreeMap::new(),
            inputs: vec![InputRequirement {
                key: key.clone(),
                window: Window::Rows(2),
                sampling: None,
                depth: 1,
                require_sizes: true,
            }],
            compute: ComputeMode::Tick,
            warmup_ns: 0,
            repair_horizon_ns: 10,
            max_age_ns: 100,
        };
        (
            def,
            [(
                key,
                InputCapability {
                    server_time: true,
                    sizes: true,
                    depth: 1,
                },
            )]
            .into(),
        )
    }
    #[test]
    fn merges_data_but_rejects_identity_and_missing_capabilities() {
        let (a, mut caps) = fixture();
        let mut b = a.clone();
        b.id = "other".into();
        b.inputs[0].window = Window::Time(100);
        let p = CompiledPlan::compile(vec![a.clone(), b], &caps).unwrap();
        assert_eq!(p.retention.len(), 1);
        assert_eq!(p.retention.values().next().unwrap().duration_ns, 100);
        assert!(CompiledPlan::compile(vec![a.clone(), a.clone()], &caps).is_err());
        caps.values_mut().next().unwrap().sizes = false;
        assert!(CompiledPlan::compile(vec![a.clone()], &caps).is_err());
        caps.values_mut().next().unwrap().sizes = true;
        caps.values_mut().next().unwrap().server_time = false;
        assert!(CompiledPlan::compile(vec![a], &caps).is_err());
        assert!(
            CompiledPlan::compile(vec![], &BTreeMap::new())
                .unwrap()
                .retention
                .is_empty()
        );
    }
}
