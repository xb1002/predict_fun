use nautilus_model::identifiers::{AccountId, ClientId, Venue};
/// 一个运行实例的执行身份；只在装配时构造，不从策略名或事件来源猜测。
#[derive(Clone, Debug)]
pub struct ExecutionBinding {
    pub client_id: ClientId,
    pub account_id: AccountId,
    pub venue: Venue,
    pub user_stream_endpoint: String,
}

/// 恢复记录只保存身份。
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExecutionIdentity {
    pub client_id: ClientId,
    pub account_id: AccountId,
    pub venue: Venue,
    pub user_stream_endpoint: String,
}

impl ExecutionBinding {
    pub fn identity(&self) -> ExecutionIdentity {
        ExecutionIdentity {
            client_id: self.client_id,
            account_id: self.account_id,
            venue: self.venue,
            user_stream_endpoint: self.user_stream_endpoint.clone(),
        }
    }
    pub fn same_identity(&self, other: &Self) -> bool {
        self.client_id == other.client_id
            && self.account_id == other.account_id
            && self.venue == other.venue
            && self.user_stream_endpoint == other.user_stream_endpoint
    }
}
