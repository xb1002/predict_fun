pub mod chain;
pub mod orders;
use nautilus_model::identifiers::AccountId;
pub fn execution_binding(
    account_id: AccountId,
    user_stream_endpoint: impl Into<String>,
) -> crate::execution_binding::ExecutionBinding {
    crate::execution_binding::ExecutionBinding {
        client_id: "PREDICT".into(),
        account_id,
        venue: "PREDICT".into(),
        user_stream_endpoint: user_stream_endpoint.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::identifiers::{ClientId, Venue};

    #[test]
    fn binding_has_independent_predict_identity() {
        let binding = execution_binding("PREDICT-001".into(), "wss://example.invalid");
        assert_eq!(binding.client_id, ClientId::from("PREDICT"));
        assert_eq!(binding.venue, Venue::from("PREDICT"));
        assert_eq!(binding.user_stream_endpoint, "wss://example.invalid");
        assert!(binding.same_identity(&execution_binding(
            "PREDICT-001".into(),
            "wss://example.invalid"
        )));
    }
}
