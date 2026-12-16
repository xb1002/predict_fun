use crate::{NormalizedEvent, Result, ensure};
use pm_contracts::{BookFreshness, CanonicalEvent, EventKind, QuoteEvent};
use serde_json::json;
use std::collections::HashMap;
#[derive(Default)]
struct Book {
    last_bbo: Option<(f64, f64, i64)>,
    last_received: Option<i64>,
}
#[derive(Default)]
pub struct OrderBooks {
    books: HashMap<String, Book>,
}
#[derive(Default)]
pub struct BookUpdate {
    pub quotes: Vec<NormalizedEvent>,
    pub freshness: Option<BookFreshness>,
}
impl OrderBooks {
    pub fn remove(&mut self, id: &str) {
        self.books.remove(id);
    }
    pub fn is_synced(&self, id: &str) -> bool {
        self.books.contains_key(id)
    }
    pub fn process(&mut self, anchor: &CanonicalEvent) -> Result<BookUpdate> {
        let CanonicalEvent::OrderBookSnapshot(snapshot) = anchor else {
            return Err(crate::Error::Invalid("expected Predict snapshot".into()));
        };
        let instrument = &snapshot.instrument_id;
        let received = snapshot.envelope.ts_init_ns;
        ensure(snapshot.envelope.source == "predict_public", "wrong feed")?;
        let bid = snapshot
            .bids
            .iter()
            .filter(|v| v.quantity > 0.)
            .map(|v| v.price)
            .max_by(f64::total_cmp);
        let ask = snapshot
            .asks
            .iter()
            .filter(|v| v.quantity > 0.)
            .map(|v| v.price)
            .min_by(f64::total_cmp);
        let bbo = bid.zip(ask).filter(|(b, a)| b <= a);
        let state = self.books.entry(instrument.clone()).or_default();
        let freshness = state
            .last_received
            .is_none_or(|t| received >= t)
            .then(|| BookFreshness {
                instrument_id: instrument.clone(),
                received_ns: received,
                source_ns: snapshot.envelope.ts_event_ns,
                valid: bbo.is_some(),
                best_bid_milli: bid.map(|p| (p * 1000.).round() as u16),
                pending_bid_milli: Vec::new(),
            });
        if freshness.as_ref().is_some_and(|f| f.valid) {
            state.last_received = Some(received);
        }
        let mut quotes = vec![];
        if let Some((bid, ask)) = bbo {
            if !state.last_bbo.is_some_and(|(b, a, t)| {
                b == bid && a == ask && i128::from(received) - i128::from(t) < 30_000_000
            }) {
                state.last_bbo = Some((
                    bid,
                    ask,
                    received.max(state.last_bbo.map_or(received, |v| v.2)),
                ));
                quotes.push(quote(anchor, instrument, bid, ask, "direct"));
            }
        }
        Ok(BookUpdate { quotes, freshness })
    }
}
fn quote(
    anchor: &CanonicalEvent,
    instrument: &str,
    bid: f64,
    ask: f64,
    suffix: &str,
) -> NormalizedEvent {
    let mut e = anchor.envelope().clone();
    e.source = "predict_public_bbo".into();
    e.stream = "quote".into();
    e.kind = EventKind::Quote;
    e.event_id = format!("{}:{suffix}:{}", e.source, e.event_id);
    NormalizedEvent {
        event: CanonicalEvent::Quote(QuoteEvent {
            envelope: e,
            instrument_id: instrument.into(),
            bid,
            ask,
        }),
        raw_payload: json!({"bid":bid,"ask":ask}),
    }
}
