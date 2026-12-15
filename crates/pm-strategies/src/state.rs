use std::collections::{BTreeMap, BTreeSet};

use pm_contracts::{OrderUpdate, Validate};
use serde::{Deserialize, Serialize};

use crate::config::{InflightOrderMode, check, non_negative_time};
use crate::{Result, StrategyError, kernel::order_update_step};

pub const STATE_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TakerIocV1MarketState {
    pub market_id: String,
    #[serde(default)]
    pub inflight_client_order_id: Option<String>,
    /// 多在途模式的完整订单集合；空集合表示旧版单在途状态。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inflight_client_order_ids: Vec<String>,
    #[serde(default)]
    pub last_terminal_client_order_id: Option<String>,
    /// 已终结订单的墓碑，防止乱序回报把较早的订单重新加入在途集合。
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub terminal_client_order_ids: BTreeSet<String>,
    pub cooldown_until_ns: i64,
}

impl TakerIocV1MarketState {
    pub fn has_inflight(&self) -> bool {
        self.inflight_client_order_id.is_some() || !self.inflight_client_order_ids.is_empty()
    }
}

impl Validate for TakerIocV1MarketState {
    fn validate(&self) -> pm_contracts::Result<()> {
        for (value, field) in [
            (Some(self.market_id.as_str()), "market_id"),
            (
                self.inflight_client_order_id.as_deref(),
                "inflight_client_order_id",
            ),
            (
                self.last_terminal_client_order_id.as_deref(),
                "last_terminal_client_order_id",
            ),
        ] {
            if let Some(value) = value {
                check(!value.trim().is_empty(), field, "必须是非空字符串")?;
            }
        }
        let mut ids = BTreeSet::new();
        for id in &self.inflight_client_order_ids {
            check(
                !id.trim().is_empty(),
                "inflight_client_order_ids",
                "订单 ID 不能为空",
            )?;
            check(
                ids.insert(id),
                "inflight_client_order_ids",
                "不能包含重复订单 ID",
            )?;
        }
        for id in &self.terminal_client_order_ids {
            check(
                !id.trim().is_empty(),
                "terminal_client_order_ids",
                "订单 ID 不能为空",
            )?;
        }
        check(
            !self
                .inflight_client_order_ids
                .iter()
                .any(|id| self.terminal_client_order_ids.contains(id))
                && self
                    .inflight_client_order_id
                    .as_ref()
                    .is_none_or(|id| !self.terminal_client_order_ids.contains(id)),
            "terminal_client_order_ids",
            "在途与终态订单不能重叠",
        )?;
        non_negative_time(self.cooldown_until_ns, "cooldown_until_ns")
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TakerIocV1State {
    pub markets: Vec<TakerIocV1MarketState>,
    pub schema_version: u32,
}

impl Default for TakerIocV1State {
    fn default() -> Self {
        Self {
            markets: Vec::new(),
            schema_version: STATE_SCHEMA_VERSION,
        }
    }
}

impl Validate for TakerIocV1State {
    fn validate(&self) -> pm_contracts::Result<()> {
        check(
            self.schema_version == STATE_SCHEMA_VERSION,
            "schema_version",
            "不支持的策略状态版本",
        )?;
        let mut seen = BTreeSet::new();
        for market in &self.markets {
            market.validate()?;
            check(
                seen.insert(&market.market_id),
                "markets",
                "包含重复 market_id",
            )?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TailIocV1State {
    pub schema_version: u32,
    pub execution: TakerIocV1State,
}

impl Default for TailIocV1State {
    fn default() -> Self {
        Self {
            schema_version: STATE_SCHEMA_VERSION,
            execution: TakerIocV1State::default(),
        }
    }
}

impl Validate for TailIocV1State {
    fn validate(&self) -> pm_contracts::Result<()> {
        check(
            self.schema_version == STATE_SCHEMA_VERSION,
            "schema_version",
            "不支持的策略状态版本",
        )?;
        self.execution.validate()
    }
}

// 两个真实策略共享生命周期，仓位仍由 ExecutionSnapshot 提供。
#[derive(Default)]
pub(crate) struct OrderState {
    markets: BTreeMap<String, TakerIocV1MarketState>,
}

impl OrderState {
    pub(crate) fn market(&self, id: &str) -> Option<&TakerIocV1MarketState> {
        self.markets.get(id)
    }

    pub(crate) fn snapshot(&self) -> TakerIocV1State {
        TakerIocV1State {
            markets: self.markets.values().cloned().collect(),
            schema_version: STATE_SCHEMA_VERSION,
        }
    }

    pub(crate) fn replace(&mut self, state: TakerIocV1State) {
        self.markets = state
            .markets
            .into_iter()
            .map(|market| (market.market_id.clone(), market))
            .collect();
    }

    pub(crate) fn update(
        &mut self,
        update: &OrderUpdate,
        cooldown_ns: i64,
        inflight_mode: InflightOrderMode,
    ) -> Result<()> {
        if update.fill_correction.is_some() {
            update.validate()?;
            return Ok(());
        }
        let current = self.market(&update.market_id);
        if inflight_mode == InflightOrderMode::Multiple
            || current.is_some_and(|state| {
                !state.inflight_client_order_ids.is_empty()
                    || !state.terminal_client_order_ids.is_empty()
            })
        {
            return self.update_multiple(update, cooldown_ns, inflight_mode);
        }
        let next = order_update_step(
            current.and_then(|state| state.inflight_client_order_id.as_deref()),
            current.and_then(|state| state.last_terminal_client_order_id.as_deref()),
            update.client_order_id.as_str(),
            update.status,
            update.ts_init_ns,
            cooldown_ns,
            current.map_or(0, |state| state.cooldown_until_ns),
        )?;
        // 未知订单终态不会新建市场状态；失败转移不会改变已有状态。
        if current.is_some()
            || next.inflight_order.is_some()
            || next.last_terminal_order.is_some()
            || next.cooldown_until_ns != 0
        {
            self.markets.insert(
                update.market_id.clone(),
                TakerIocV1MarketState {
                    market_id: update.market_id.clone(),
                    inflight_client_order_id: next.inflight_order.map(str::to_owned),
                    inflight_client_order_ids: Vec::new(),
                    last_terminal_client_order_id: next.last_terminal_order.map(str::to_owned),
                    terminal_client_order_ids: BTreeSet::new(),
                    cooldown_until_ns: next.cooldown_until_ns,
                },
            );
        }
        Ok(())
    }

    fn update_multiple(
        &mut self,
        update: &OrderUpdate,
        cooldown_ns: i64,
        inflight_mode: InflightOrderMode,
    ) -> Result<()> {
        use pm_contracts::OrderEventStatus::*;
        let current = self.markets.get(&update.market_id);
        let active = current.is_some_and(|state| {
            state.inflight_client_order_id.as_ref() == Some(&update.client_order_id)
                || state
                    .inflight_client_order_ids
                    .contains(&update.client_order_id)
        });
        let terminal = current.is_some_and(|state| {
            state.last_terminal_client_order_id.as_ref() == Some(&update.client_order_id)
                || state
                    .terminal_client_order_ids
                    .contains(&update.client_order_id)
        });
        // 所有可能失败的检查放在可变借用前，回报失败时不能留下部分状态。
        if matches!(update.status, Submitted | Accepted | PartiallyFilled)
            && !active
            && !terminal
            && inflight_mode == InflightOrderMode::Single
            && current.is_some_and(TakerIocV1MarketState::has_inflight)
        {
            return Err(StrategyError::ConflictingOrder);
        }
        let cooldown = if active && matches!(update.status, Filled | Canceled | Rejected | Expired)
        {
            Some(
                update
                    .ts_init_ns
                    .checked_add(cooldown_ns)
                    .ok_or(StrategyError::CooldownOverflow)?,
            )
        } else {
            None
        };
        let next = self
            .markets
            .entry(update.market_id.clone())
            .or_insert_with(|| TakerIocV1MarketState {
                market_id: update.market_id.clone(),
                inflight_client_order_id: None,
                inflight_client_order_ids: Vec::new(),
                last_terminal_client_order_id: None,
                terminal_client_order_ids: BTreeSet::new(),
                cooldown_until_ns: 0,
            });
        if let Some(id) = &next.inflight_client_order_id
            && !next.inflight_client_order_ids.contains(id)
        {
            next.inflight_client_order_ids.push(id.clone());
        }
        if let Some(id) = &next.last_terminal_client_order_id
            && !next.terminal_client_order_ids.contains(id)
        {
            next.terminal_client_order_ids.insert(id.clone());
        }
        match update.status {
            Submitted | Accepted | PartiallyFilled => {
                if !active && !terminal {
                    next.inflight_client_order_ids
                        .push(update.client_order_id.clone());
                }
            }
            Filled | Canceled | Rejected | Expired | Denied => {
                if active {
                    next.inflight_client_order_ids
                        .retain(|id| id != &update.client_order_id);
                    if let Some(until) = cooldown {
                        next.cooldown_until_ns = next.cooldown_until_ns.max(until);
                    }
                    next.last_terminal_client_order_id = Some(update.client_order_id.clone());
                    next.terminal_client_order_ids
                        .insert(update.client_order_id.clone());
                } else if !next
                    .terminal_client_order_ids
                    .contains(&update.client_order_id)
                {
                    // 终态可能先于 Submitted 到达；保留墓碑但不凭未知订单开启冷却。
                    next.terminal_client_order_ids
                        .insert(update.client_order_id.clone());
                }
            }
        }
        next.inflight_client_order_id = next.inflight_client_order_ids.first().cloned();
        Ok(())
    }
}
