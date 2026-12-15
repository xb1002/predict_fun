use super::*;
use crate::ingestion::{EventKey, Ingestion, Lease, PartitionKey, SourceBatch, SourceUnit};

#[derive(Default)]
pub(super) struct Prices {
    versions: HashMap<PartitionKey, u64>,
}
impl Prices {
    pub(super) fn binance(
        &mut self,
        record: crate::NormalizedEvent,
        lease: &Lease,
        ingestion: &Ingestion,
        feed: &LiveDataFeed,
    ) -> Result<()> {
        let unit = SourceUnit::record(lease, &record)?;
        let EventKey::Sequence(sequence) = unit.key else {
            unreachable!()
        };
        let mut reason = None;
        ingestion.ingest(
            SourceBatch { units: vec![unit] },
            record
                .envelope()
                .ingest_track
                .as_deref()
                .unwrap_or("unknown"),
            |a| {
                if !a.conflicts.is_empty() {
                    reason = Some("conflict");
                    return Ok(());
                }
                if a.accepted.is_empty() {
                    return Ok(());
                }
                if self
                    .versions
                    .get(&lease.key)
                    .is_some_and(|v| sequence <= *v)
                {
                    reason = Some("late_drop");
                    feed.capture_event(record.clone());
                    return Ok(());
                }
                let CanonicalEvent::Quote(quote) = &record.event else {
                    unreachable!()
                };
                crate::ensure(
                    quote.bid > 0.0 && quote.ask > 0.0 && quote.bid <= quote.ask,
                    "invalid Binance BBO",
                )?;
                self.versions.insert(lease.key.clone(), sequence);
                feed.publish_ready(record.clone());
                Ok(())
            },
        )?;
        if let Some(reason) = reason {
            ingestion.diagnose(lease, reason);
        }
        Ok(())
    }
}
