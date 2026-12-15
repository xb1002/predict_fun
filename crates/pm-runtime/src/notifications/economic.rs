use super::*;
use pm_contracts::{
    Validate,
    auxiliary::{FillFact, FillStage, OrderFact},
};

#[derive(Serialize, Deserialize)]
pub(super) struct Notice {
    fact: FillFact,
    slot: u64,
}

fn amount(value: &str) -> String {
    let padded = format!("{value:0>19}");
    let (whole, fraction) = padded.split_at(padded.len() - 18);
    let fraction = fraction.trim_end_matches('0');
    if fraction.is_empty() {
        whole.into()
    } else {
        format!("{whole}.{fraction}")
    }
}

pub(super) fn identity(row: &Value) -> String {
    let instance = &row["instance"];
    if instance.is_null() {
        return String::new();
    }
    format!(
        "\nvenue={} mode={} instance={}",
        text(&instance["venue"]),
        text(&instance["execution_mode"]),
        text(&instance["instance_id"])
    )
}

impl NotificationState {
    pub(super) fn ingest_economic(&mut self, row: &Value) -> Result<()> {
        if row["kind"] == "order_state" {
            let f: OrderFact = serde_json::from_value(row["data"].clone())?;
            let key = format!(
                "order:{}:{}:{}:{}:{}",
                text(&row["instance"]["instance_id"]),
                text(&row["run_id"]),
                f.client_order_id,
                f.status,
                row["timestamp_ns"]
            );
            let message = format!(
                "[ORDER EVENT]\nevent={} client_order_id={}\nmarket={}\nfilled_net_wei={}\nlocal_to_post_ms=- post_http_ms=- post_to_wss_ms=- server_to_wss_ms=-{}",
                f.status,
                f.client_order_id,
                text(&row["market_id"]),
                f.cumulative_net_quantity_wei.as_deref().unwrap_or("-"),
                identity(row)
            );
            return self.enqueue(key, message);
        }
        let f: FillFact = serde_json::from_value(row["data"].clone())?;
        f.validate()?;
        if !row["instance"].is_null() {
            ensure!(
                row["instance"]["instance_id"] == f.run.instance_id
                    && row["instance"]["venue"] == f.identity.venue.as_str(),
                "通知成交实例冲突"
            );
        }
        let key = f.key();
        let mut changed = false;
        let mut slot = None;
        if let Some(old) = self.economic.get(&key) {
            if f.revision < old.fact.revision {
                return Ok(());
            }
            if f.revision == old.fact.revision {
                let mut same = f.clone();
                same.run.run_id.clone_from(&old.fact.run.run_id);
                ensure!(same == old.fact, "通知相同成交版本冲突");
                return Ok(());
            }
            ensure!(
                old.fact.stage != FillStage::Confirmed || f.stage != FillStage::Provisional,
                "通知已确认成交回退"
            );
            ensure!(
                old.fact.economic_at_ns == f.economic_at_ns
                    && old.fact.side == f.side
                    && old.fact.outcome == f.outcome,
                "通知修订改变成交身份"
            );
            changed = old.fact.net_quantity_wei != f.net_quantity_wei
                || old.fact.fee_wei != f.fee_wei
                || old.fact.cash_wei != f.cash_wei
                || old.fact.stage != f.stage && f.stage == FillStage::Failed;
            slot = Some(old.slot);
        }
        let pending = slot
            .and_then(|s| s.checked_sub(self.sent))
            .filter(|s| (*s as usize) < self.pending.len());
        let sent = slot.is_some() && pending.is_none();
        let header = if sent {
            "[FEE REVISION]"
        } else {
            "[FILL FACT]"
        };
        let message = format!(
            "{header}\nvenue={} market={} instance={}\nclient_order_id={} settlement={} revision={} stage={:?}\neconomic_time={} confirmed_time={}\nside={} outcome={} gross_shares={} net_shares={}\nactual_cash={} fee={} fee_asset={} estimated={}\nlocal_to_post_ms=- post_http_ms=- post_to_wss_ms=- server_to_wss_ms=-{}",
            f.identity.venue.as_str(),
            f.identity.key(),
            f.run.instance_id,
            f.client_order_id,
            f.settlement_id,
            f.revision,
            f.stage,
            timestamp(&json!(f.economic_at_ns)),
            timestamp(&json!(f.confirmed_at_ns)),
            f.side,
            f.outcome,
            amount(&f.gross_quantity_wei),
            amount(&f.net_quantity_wei),
            amount(&f.cash_wei),
            amount(&f.fee_wei),
            f.fee_asset,
            f.fee_estimated,
            identity(row)
        );
        let slot = if let Some(index) = pending {
            self.pending[index as usize] = message;
            self.sent + index
        } else if !sent || changed {
            let slot = self.sent + self.pending.len() as u64;
            self.enqueue(format!("fact:{key}:{}", f.revision), message)?;
            slot
        } else {
            slot.unwrap()
        };
        self.economic.insert(key, Notice { fact: f, slot });
        ensure!(
            self.economic.len() <= CAPACITY * 2,
            "通知成交去重状态超过上限"
        );
        Ok(())
    }
}
