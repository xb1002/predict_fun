use std::future::Future;

use serde::{Serialize, de::DeserializeOwned};

use crate::{
    CanonicalEvent, DecisionContext, MarketSnapshot, OrderUpdate, PricingResult, SubmitResult,
    TradeIntent,
};

/// 逐条拉取事件；None 表示数据源结束，不绑定具体异步运行时。
pub trait DataFeed {
    type Error;

    fn next_event(
        &mut self,
    ) -> impl Future<Output = std::result::Result<Option<CanonicalEvent>, Self::Error>>;
}

pub trait Pricer {
    type Error;

    fn price(
        &mut self,
        snapshot: &MarketSnapshot,
    ) -> std::result::Result<PricingResult, Self::Error>;
}

pub trait Strategy {
    type Error;

    fn decide(
        &mut self,
        context: &DecisionContext,
    ) -> std::result::Result<Vec<TradeIntent>, Self::Error>;
}

pub trait ManagedStrategy: Strategy {
    type State: Serialize + DeserializeOwned;

    fn on_order_update(&mut self, update: &OrderUpdate) -> std::result::Result<(), Self::Error>;
    fn snapshot_state(&self) -> Self::State;
    fn restore_state(&mut self, state: Self::State) -> std::result::Result<(), Self::Error>;
}

pub trait ExecutionGateway {
    type Error;

    fn execute(
        &mut self,
        intent: &TradeIntent,
    ) -> impl Future<Output = std::result::Result<SubmitResult, Self::Error>>;
}
