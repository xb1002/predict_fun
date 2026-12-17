use crate::{Result, Validate, auxiliary::Venue, validation::non_empty};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionOperation {
    Cancel,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionCommandResult {
    Requested,
    Succeeded,
    Rejected,
    OutcomeUnknown,
}

/// 命令结果不改变订单生命周期；not_before_ns 由适配器验证后提供。
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionCommandUpdate {
    pub venue: Venue,
    pub market_id: String,
    pub instrument_id: String,
    pub client_order_id: String,
    pub venue_order_id: Option<String>,
    pub operation: ExecutionOperation,
    pub result: ExecutionCommandResult,
    pub reason: String,
    pub source: String,
    pub ts_init_ns: i64,
    pub attempt: Option<u64>,
    pub not_before_ns: Option<i64>,
    #[serde(default)]
    pub venue_details: std::collections::BTreeMap<String, serde_json::Value>,
}

impl Validate for ExecutionCommandUpdate {
    fn validate(&self) -> Result<()> {
        non_empty(&self.market_id, "market_id")?;
        non_empty(&self.instrument_id, "instrument_id")?;
        non_empty(&self.client_order_id, "client_order_id")?;
        non_empty(&self.source, "source")?;
        if self.result == ExecutionCommandResult::Rejected {
            non_empty(&self.reason, "reason")?;
        }
        Ok(())
    }
}

/// IOC/FAK 立即成交可成交部分并取消余量；FOK 全成或不成；post-only 独立于有效期。
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderCapability {
    Implemented,
    NotImplemented,
    UnsupportedCombination,
}

pub fn order_capability(
    venue: Venue,
    kind: crate::OrderKind,
    tif: crate::TimeInForce,
    post_only: bool,
) -> OrderCapability {
    use crate::{OrderKind, TimeInForce};
    if (post_only
        && (kind != OrderKind::Limit || !matches!(tif, TimeInForce::Gtc | TimeInForce::Gtd)))
        || (kind == OrderKind::Market && !matches!(tif, TimeInForce::Ioc | TimeInForce::Fok))
        || (venue == Venue::Predict
            && kind == OrderKind::Limit
            && !matches!(tif, TimeInForce::Gtc | TimeInForce::Gtd))
    {
        return OrderCapability::UnsupportedCombination;
    }
    OrderCapability::Implemented
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn capabilities_keep_fak_alias_and_separate_venue_implementation() {
        use crate::{OrderKind, TimeInForce};
        assert_eq!(
            serde_json::from_str::<TimeInForce>("\"FAK\"").unwrap(),
            TimeInForce::Ioc
        );
        for venue in [Venue::Predict] {
            for kind in [OrderKind::Limit, OrderKind::Market] {
                for tif in [
                    TimeInForce::Gtc,
                    TimeInForce::Gtd,
                    TimeInForce::Ioc,
                    TimeInForce::Fok,
                ] {
                    for post_only in [false, true] {
                        let resting = matches!(tif, TimeInForce::Gtc | TimeInForce::Gtd);
                        let supported = match kind {
                            OrderKind::Limit => resting,
                            OrderKind::Market => !resting && !post_only,
                        };
                        assert_eq!(
                            order_capability(venue, kind, tif, post_only),
                            if supported {
                                OrderCapability::Implemented
                            } else {
                                OrderCapability::UnsupportedCombination
                            },
                            "{venue:?} {kind:?} {tif:?} post_only={post_only}"
                        );
                    }
                }
            }
        }
    }
    #[test]
    fn locked_command_round_trip_keeps_raw_deadline_and_no_order_status() {
        let mut event = ExecutionCommandUpdate {
            venue: Venue::Predict,
            market_id: "1".into(),
            instrument_id: "yes".into(),
            client_order_id: "c".into(),
            venue_order_id: Some("v".into()),
            operation: ExecutionOperation::Cancel,
            result: ExecutionCommandResult::Rejected,
            reason: "locked".into(),
            source: "rest".into(),
            ts_init_ns: 1,
            attempt: Some(1),
            not_before_ns: None,
            venue_details: Default::default(),
        };
        for value in [
            serde_json::Value::Null,
            serde_json::json!("2026-11-07T08:00:00.150Z"),
        ] {
            event
                .venue_details
                .insert("removalLockedUntil".into(), value);
            let json = crate::to_json(&event).unwrap();
            assert_eq!(
                crate::from_json::<ExecutionCommandUpdate>(&json).unwrap(),
                event
            );
            assert!(!json.contains("\"status\""));
        }
        event.venue_details.clear();
        assert!(
            !crate::to_json(&event)
                .unwrap()
                .contains("removalLockedUntil")
        );
    }
}
