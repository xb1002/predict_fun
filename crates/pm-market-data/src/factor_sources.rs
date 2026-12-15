//! 启动期合并的因子采集需求；旧配置为空时不产生额外订阅。
use crate::{Result, ensure};
use pm_contracts::{Validate, factors::*};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Default)]
pub struct FactorSourcePlan {
    pub inputs: BTreeSet<InputKey>,
}
impl FactorSourcePlan {
    pub fn new(inputs: impl IntoIterator<Item = InputKey>) -> Result<Self> {
        let inputs: BTreeSet<_> = inputs.into_iter().collect();
        for key in &inputs {
            key.validate()?;
            ensure(
                key.kind == InputKind::Bar
                    && key.source == "binance"
                    && key.period_ns == Some(1_000_000_000),
                format!("unsupported factor source capability: {key:?}"),
            )?;
        }
        Ok(Self { inputs })
    }
}
