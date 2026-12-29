use super::{
    account::{Account, integer},
    execution_state::{PredictExecutionState, RecoveryStatus},
    recovery::ReadSnapshot,
    rest::PredictRest,
    rpc::{ConfirmedBlock, PredictRpc},
    settlement::Phase,
};
use alloy_primitives::{Address, U256};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

const DUST_WEI: u64 = 10_000_000_000_000_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct InventoryAdjustment {
    pub sequence: u64,
    pub account: Address,
    pub block: ConfirmedBlock,
    pub previous: HashMap<String, U256>,
    pub target: HashMap<String, U256>,
    pub previous_collateral: U256,
    pub target_collateral: U256,
    pub reason: String,
    #[serde(default)]
    pub covered_settlements: HashSet<(String, String)>,
    #[serde(default)]
    pub covered_external_fills: BTreeMap<String, U256>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub zero_payout_balances: BTreeMap<String, U256>,
    // 返佣份额可能没有同向订单。结算后 REST 隐藏零赔付持仓，仍需能定位市场。
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub position_markets: BTreeMap<String, u64>,
}

pub(crate) struct InventoryProof {
    pub account: Address,
    pub block: ConfirmedBlock,
    pub positions: HashMap<String, U256>,
    pub collateral: U256,
    pub contracts: BTreeMap<String, Address>,
    pub covered_settlements: HashSet<(String, String)>,
    pub covered_external_fills: BTreeMap<String, U256>,
    pub zero_payout_balances: BTreeMap<String, U256>,
    pub position_markets: BTreeMap<String, u64>,
}

pub(crate) struct InventoryRequest {
    pub(super) known: super::execution_state::KnownOrders,
    positions: HashMap<String, U256>,
    collateral: U256,
    contracts: Arc<BTreeMap<String, Address>>,
    archived: Arc<super::account::history::Markets>,
    markets: Arc<super::execution_state::MarketTokens>,
    token_markets: BTreeMap<String, u64>,
    gross: BTreeMap<String, U256>,
    confirmed: HashSet<(String, String)>,
    unresolved: bool,
    bootstrap: bool,
    initialized: bool,
    previous_proof: Option<Arc<InventoryAdjustment>>,
    created: BTreeMap<String, i64>,
    external_covered: BTreeMap<String, U256>,
    zero_payout_balances: BTreeMap<String, U256>,
    signals: HashSet<(String, String)>,
    observed_hashes: HashSet<String>,
}

impl InventoryRequest {
    pub fn signal_hashes(&self) -> impl Iterator<Item = &String> {
        self.observed_hashes.iter()
    }

    pub fn needs_external_proof(&self, gross: &BTreeMap<String, U256>) -> bool {
        !self.signals.is_empty()
            || gross.iter().any(|(hash, value)| {
                *value != self.external_covered.get(hash).copied().unwrap_or_default()
            })
    }

    pub fn new(account: &Account, state: &PredictExecutionState) -> Result<Self> {
        let mut request = Self {
            known: state.by_hash.clone(),
            positions: account.positions.clone(),
            collateral: account.collateral,
            contracts: account.token_contracts.clone(),
            archived: state.archived_markets.clone(),
            markets: state.market_tokens.clone(),
            token_markets: state.retired_tokens.clone(),
            gross: BTreeMap::new(),
            confirmed: HashSet::new(),
            unresolved: false,
            bootstrap: !account.baseline_verified,
            initialized: account.updated_at_ns > 0,
            previous_proof: account.last_inventory_adjustment.clone(),
            created: BTreeMap::new(),
            external_covered: account
                .last_inventory_adjustment
                .as_ref()
                .map(|a| a.covered_external_fills.clone())
                .unwrap_or_default(),
            zero_payout_balances: account
                .last_inventory_adjustment
                .as_ref()
                .map(|a| a.zero_payout_balances.clone())
                .unwrap_or_default(),
            signals: account
                .external_signals
                .iter()
                .flat_map(|(hash, ids)| ids.iter().map(move |id| (hash.clone(), id.clone())))
                .collect(),
            observed_hashes: account.external_signals.keys().cloned().collect(),
        };
        if let Some(last) = &account.last_inventory_adjustment {
            request.token_markets.extend(last.position_markets.clone());
        }
        for r in state.projected_records(false) {
            let (Some(d), Some(hash)) = (&r.details, &r.order_hash) else {
                continue;
            };
            let hash = hash.to_ascii_lowercase();
            request.created.insert(hash.clone(), d.created_at_ns);
            request.gross.insert(hash.clone(), integer(&d.filled_wei)?);
            request.unresolved |= matches!(
                r.status,
                RecoveryStatus::Unknown | RecoveryStatus::Prepared | RecoveryStatus::Submitted
            ) || d
                .settlements
                .values()
                .any(|e| e.phase == Phase::Provisional)
                || (d.settlements.is_empty() && !d.applied_settlement_ids.is_empty());
            for (id, entry) in &d.settlements {
                if entry.phase == Phase::Confirmed {
                    request.confirmed.insert((hash.clone(), id.clone()));
                }
            }
        }
        for id in &state.retired_fills {
            let old = &state.retired[id];
            let hash = old.order_hash.to_ascii_lowercase();
            request.gross.insert(hash.clone(), integer(&old.gross)?);
            for (id, entry) in &old.settlements {
                if entry.phase == Phase::Confirmed {
                    request.confirmed.insert((hash.clone(), id.clone()));
                }
            }
        }
        Ok(request)
    }

    // 在查询任务发出首个请求前展开市场映射，保持校验顺序。
    pub(super) fn prepare_markets(&mut self) -> Result<()> {
        let markets = std::mem::take(&mut self.markets);
        for (market, tokens) in markets.iter() {
            let id = market.parse()?;
            for token in tokens.iter().flatten() {
                self.token_markets.insert(token.clone(), id);
            }
        }
        Ok(())
    }

    fn import_history(&mut self) {
        for market in self.archived.values() {
            market.append_inventory(&mut self.gross, &mut self.created, &mut self.confirmed);
        }
    }

    pub async fn read(
        mut self,
        snapshot: &ReadSnapshot,
        raw_positions: &[serde_json::Value],
        rest: &PredictRest,
        rpc: &PredictRpc,
        wallet: Address,
    ) -> Result<Option<InventoryProof>> {
        if self.unresolved || snapshot.pending {
            return Ok(None);
        }
        // 远端有订单或余额出现差异时需要历史总量和成交证据。
        if !snapshot.remote.is_empty() {
            self.import_history();
        }
        if snapshot
            .remote
            .iter()
            .filter(|(hash, _)| self.known.contains(hash))
            .any(|(hash, remote)| {
                remote.as_ref().is_none_or(|r| {
                    integer(&r.amount_filled).ok()
                        != Some(self.gross.get(hash).copied().unwrap_or_default())
                })
            })
        {
            return Ok(None);
        }
        let mut tokens: HashSet<_> = self
            .positions
            .keys()
            .chain(snapshot.positions.keys())
            .cloned()
            .collect();
        let differs = tokens.iter().any(|token| {
            self.positions
                .get(token)
                .copied()
                .unwrap_or_default()
                .abs_diff(snapshot.positions.get(token).copied().unwrap_or_default())
                >= U256::from(DUST_WEI)
        });
        for order in snapshot
            .open
            .iter()
            .chain(snapshot.remote.values().filter_map(Option::as_ref))
        {
            if self.known.contains(&order.hash().to_ascii_lowercase()) {
                continue;
            }
            self.token_markets
                .insert(order.token_id().into(), order.market_id);
            tokens.insert(order.token_id().to_owned());
        }
        if !self.bootstrap
            && !differs
            && (!self.initialized || self.collateral == snapshot.collateral)
            && !snapshot.external_unverified
        {
            return Ok(None);
        }
        if snapshot.remote.is_empty() {
            self.import_history();
        }
        for row in raw_positions {
            if let (Some(token), Some(market)) = (
                row["outcome"]["onChainId"].as_str(),
                row["market"]["id"]
                    .as_u64()
                    .or_else(|| row["marketId"].as_u64()),
            ) {
                self.token_markets.insert(token.into(), market);
            }
        }
        for token in &tokens {
            if self.contracts.contains_key(token) {
                continue;
            }
            let Some(market) = self.token_markets.get(token) else {
                return Ok(None);
            };
            let Some(metadata) = rest.inventory_market(*market).await? else {
                return Ok(None);
            };
            ensure!(
                metadata["id"].as_u64() == Some(*market),
                "Predict inventory market identity mismatch"
            );
            let neg = metadata["isNegRisk"]
                .as_bool()
                .ok_or_else(|| anyhow::anyhow!("Predict inventory risk metadata missing"))?;
            let yield_bearing = metadata["isYieldBearing"]
                .as_bool()
                .ok_or_else(|| anyhow::anyhow!("Predict inventory yield metadata missing"))?;
            let outcomes = metadata["outcomes"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("Predict inventory outcomes missing"))?;
            ensure!(
                outcomes
                    .iter()
                    .filter(|o| o["onChainId"].as_str() == Some(token))
                    .count()
                    == 1,
                "Predict inventory token mapping mismatch"
            );
            Arc::make_mut(&mut self.contracts).insert(
                token.clone(),
                pm_nautilus::venue::predict::chain::conditional_tokens(
                    rpc.chain_id(),
                    neg,
                    yield_bearing,
                )?,
            );
        }
        let block = rpc.confirmed_block().await?;
        let mut required = self.confirmed.clone();
        let mut coverage = self.confirmed.clone();
        if let Some(last) = &self.previous_proof {
            let (previous, covered) = (&last.block, &last.covered_settlements);
            if previous.number <= block.number && rpc.canonical(previous).await? {
                required.retain(|key| !covered.contains(key));
                coverage.extend(covered.iter().cloned());
            } else {
                self.external_covered.clear();
                self.zero_payout_balances.clear();
            }
        }
        required.extend(self.signals.iter().cloned());
        let external_targets: BTreeMap<_, _> = snapshot
            .external_gross
            .iter()
            .filter(|(hash, value)| {
                **value
                    != self
                        .external_covered
                        .get(*hash)
                        .copied()
                        .unwrap_or_default()
                    || self.signals.iter().any(|(h, _)| h == *hash)
            })
            .map(|(hash, value)| (hash.clone(), *value))
            .collect();
        if !required.is_empty() || !external_targets.is_empty() {
            let since = required
                .iter()
                .filter_map(|(hash, _)| self.created.get(hash))
                .min()
                .map(|ns| (ns / 1_000_000 - 60_000).max(0));
            let rows = rest
                .matches(
                    &wallet.to_checksum(None),
                    if external_targets.is_empty() {
                        since
                    } else {
                        None
                    },
                )
                .await?;
            let mut covered = HashSet::new();
            let mut verified = HashSet::new();
            let mut external_totals = BTreeMap::<String, U256>::new();
            let mut external_ids = HashSet::new();
            for row in &rows {
                let (Some(id), Some(tx)) = (
                    row["settlementId"].as_str(),
                    row["transactionHash"].as_str(),
                ) else {
                    continue;
                };
                for party in row["makers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .chain(std::iter::once(&row["taker"]))
                {
                    let Some(hash) = party["hash"].as_str() else {
                        continue;
                    };
                    let key = (hash.to_ascii_lowercase(), id.to_owned());
                    if !required.contains(&key) && !external_targets.contains_key(&key.0) {
                        continue;
                    }
                    if !verified.contains(tx) {
                        if !rpc.included(tx, &block).await? {
                            return Ok(None);
                        }
                        verified.insert(tx.to_owned());
                    }
                    coverage.insert(key.clone());
                    if required.contains(&key) {
                        covered.insert(key.clone());
                    }
                    if external_targets.contains_key(&key.0) && external_ids.insert(key.clone()) {
                        let value = party["amount"].as_str().ok_or_else(|| {
                            anyhow::anyhow!("Predict external match amount missing")
                        })?;
                        let total = external_totals.entry(key.0).or_default();
                        *total = total.checked_add(integer(value)?).ok_or_else(|| {
                            anyhow::anyhow!("Predict external match total overflow")
                        })?;
                    }
                }
            }
            if covered != required {
                return Ok(None);
            }
            if external_targets.iter().any(|(hash, value)| {
                *value != external_totals.get(hash).copied().unwrap_or_default()
            }) {
                return Ok(None);
            }
        }
        // 必须核验旧的零仓位。按合约分组，每组复用同一份顺序来关联返回值。
        let mut balances = Vec::with_capacity(tokens.len());
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for token in tokens {
            groups
                .entry(self.contracts[&token])
                .or_default()
                .push(token);
        }
        for (contract, group) in groups {
            let ids = group
                .iter()
                .map(|id| integer(id))
                .collect::<Result<Vec<_>>>()?;
            let values = rpc.outcomes_at(contract, wallet, &ids, &block).await?;
            balances.extend(group.into_iter().zip(values));
        }
        let mut positions = HashMap::new();
        for (token, balance) in balances {
            let venue = snapshot.positions.get(&token).copied().unwrap_or_default();
            if balance != venue {
                // 到期后 Predict 隐藏零赔付份额，链上仍可能留有实物。保留余额供审计。
                if !venue.is_zero()
                    || (self.zero_payout_balances.get(&token) != Some(&balance)
                        && !self.verified_loser(&token, rest, rpc, &block).await?)
                {
                    return Ok(None);
                }
                self.zero_payout_balances.insert(token.clone(), balance);
            } else {
                self.zero_payout_balances.remove(&token);
            }
            positions.insert(token, venue);
        }
        let collateral = rpc.collateral_at(wallet, &block).await?;
        if collateral != snapshot.collateral || !rpc.canonical(&block).await? {
            return Ok(None);
        }
        self.external_covered
            .extend(snapshot.external_gross.clone());
        self.token_markets
            .retain(|token, _| positions.get(token).is_some_and(|v| !v.is_zero()));
        Ok(Some(InventoryProof {
            position_markets: self.token_markets,
            account: wallet,
            block,
            positions,
            collateral,
            contracts: Arc::unwrap_or_clone(self.contracts),
            covered_settlements: coverage,
            covered_external_fills: self.external_covered,
            zero_payout_balances: self.zero_payout_balances,
        }))
    }

    async fn residual_market(
        &self,
        token: &str,
        rest: &PredictRest,
    ) -> Result<Option<(u64, serde_json::Value)>> {
        if let Some(&id) = self.token_markets.get(token) {
            return Ok(rest.inventory_market(id).await?.map(|m| (id, m)));
        }
        // 旧基线只存合约。用仍在账上的另一侧定位候选市场，必须同时匹配两个份额 ID。
        for (other, held) in &self.positions {
            if held.is_zero() || self.contracts.get(other) != self.contracts.get(token) {
                continue;
            }
            let Some(&id) = self.token_markets.get(other) else {
                continue;
            };
            let Some(market) = rest.inventory_market(id).await? else {
                continue;
            };
            if let Some(pair) = market["outcomes"].as_array()
                && pair.len() == 2
                && [other.as_str(), token]
                    .iter()
                    .all(|t| pair.iter().any(|o| o["onChainId"].as_str() == Some(*t)))
            {
                return Ok(Some((id, market)));
            }
        }
        Ok(None)
    }

    async fn verified_loser(
        &self,
        token: &str,
        rest: &PredictRest,
        rpc: &PredictRpc,
        block: &ConfirmedBlock,
    ) -> Result<bool> {
        let Some((id, market)) = self.residual_market(token, rest).await? else {
            return Ok(false);
        };
        if market["id"].as_u64() != Some(id)
            || market["status"] != "RESOLVED"
            || market["tradingStatus"] != "CLOSED"
        {
            return Ok(false);
        }
        let Some(outcomes) = market["outcomes"].as_array().filter(|v| v.len() == 2) else {
            return Ok(false);
        };
        let mut found = outcomes
            .iter()
            .filter(|o| o["onChainId"].as_str() == Some(token));
        let Some(outcome) = found.next() else {
            return Ok(false);
        };
        if found.next().is_some()
            || outcome["status"] != "LOST"
            || outcome["settlementStatus"] != "LOST"
            || outcome["payoutPerShare"].as_f64() != Some(0.)
        {
            return Ok(false);
        }
        let index = match outcome["indexSet"].as_u64() {
            Some(1) => 0,
            Some(2) => 1,
            _ => return Ok(false),
        };
        let Some(condition) = market["conditionId"].as_str().and_then(|v| v.parse().ok()) else {
            return Ok(false);
        };
        rpc.zero_payout_at(self.contracts[token], condition, index, block)
            .await
    }
}

#[cfg(test)]
impl InventoryRequest {
    pub(super) fn assert_equivalent(mut self, mut expected: Self) {
        self.prepare_markets().unwrap();
        expected.prepare_markets().unwrap();
        self.import_history();
        expected.import_history();
        assert_eq!(self.gross, expected.gross);
        assert_eq!(self.confirmed, expected.confirmed);
        assert_eq!(self.created, expected.created);
        assert_eq!(self.token_markets, expected.token_markets);
        assert_eq!(self.contracts, expected.contracts);
        assert_eq!(self.unresolved, expected.unresolved);
        assert_eq!(self.signals, expected.signals);
    }
}
