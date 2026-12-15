use crate::LiveConfig;

pub const BINANCE_SOURCE: &str = "binance";
pub const PREDICT_PUBLIC_SOURCE: &str = "predict_public";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataRole {
    BinanceBbo,
    ClosedKline,
    VenueBook,
    ChainlinkPoint,
    SettlementObservation,
    ConfirmedResolution,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataPurpose {
    MarketBaseline,
    Pricing,
    ModelHistory,
    MarketQuotes,
    Settlement,
    Auxiliary,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataRequirement {
    /// 装配时显式指定的来源身份，不从行情事件的 source 字段推断用途。
    pub source: String,
    pub role: DataRole,
    pub purpose: DataPurpose,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DataRequirements {
    pub subscriptions: Vec<DataRequirement>,
}

impl DataRequirements {
    pub fn needs_source(&self, source: &str) -> bool {
        self.subscriptions.iter().any(|r| r.source == source)
    }
}

impl LiveConfig {
    pub fn data_requirements(&self) -> DataRequirements {
        use DataPurpose as Purpose;
        use DataRole as Role;

        let mut subscriptions = Vec::new();
        let mut add = |source: &str, role, purpose| {
            subscriptions.push(DataRequirement {
                source: source.into(),
                role,
                purpose,
            });
        };
        if self.binance.as_ref().is_some_and(|c| c.enabled) {
            add(BINANCE_SOURCE, Role::BinanceBbo, Purpose::Pricing);
            add(BINANCE_SOURCE, Role::ClosedKline, Purpose::ModelHistory);
        }
        if self.predict_public.as_ref().is_some_and(|c| c.enabled) {
            add(
                PREDICT_PUBLIC_SOURCE,
                Role::VenueBook,
                Purpose::MarketQuotes,
            );
            add(
                PREDICT_PUBLIC_SOURCE,
                Role::ChainlinkPoint,
                Purpose::MarketBaseline,
            );
            add(
                PREDICT_PUBLIC_SOURCE,
                Role::SettlementObservation,
                Purpose::Settlement,
            );
        }
        DataRequirements { subscriptions }
    }
}
