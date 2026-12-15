use crate::{CaptureRecord, Error, MetadataRecord, Result, ensure};
use pm_contracts::{
    CanonicalEvent, Validate,
    auxiliary::{MarketKey, Venue},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Market {
    pub identity: MarketKey,
    pub slug: String,
    #[serde(default)]
    pub start_ns: i64,
    pub expiry_ns: i64,
    pub instruments: Vec<String>,
    pub snapshot_seen: bool,
    pub gap: bool,
    pub ready: bool,
    pub last_sequence: u64,
}

pub(super) fn definition(m: &MetadataRecord) -> Result<Option<Market>> {
    if m.stream != "market_definition" {
        return Ok(None);
    }
    let (venue, network, product, native, slug, start, expiry, instruments) =
        match m.source.as_str() {
            "predict_public" => {
                let p: crate::sources::predict::PredictMarket =
                    serde_json::from_value(m.payload.clone())?;
                (
                    Venue::Predict,
                    "56".into(),
                    "btc-5m".into(),
                    p.market_id,
                    p.slug,
                    p.start_ns,
                    p.expiry_ns,
                    vec![p.yes_id, p.no_id],
                )
            }
            _ => return Ok(None),
        };
    ensure(
        expiry > 0 && instruments.len() == 2 && instruments[0] != instruments[1],
        "invalid replay market definition",
    )?;
    let identity = MarketKey {
        venue,
        network,
        product,
        native_market_id: native,
    };
    identity
        .validate()
        .map_err(|e| Error::Invalid(e.to_string()))?;
    Ok(Some(Market {
        identity,
        slug,
        start_ns: start,
        expiry_ns: expiry,
        instruments,
        snapshot_seen: false,
        gap: false,
        ready: false,
        last_sequence: 0,
    }))
}

pub(super) fn observe(
    markets: &mut BTreeMap<String, Market>,
    record: &CaptureRecord,
    sequence: u64,
) -> Result<Option<String>> {
    if let CaptureRecord::Metadata(m) = record {
        if let Some(mut market) = definition(m)? {
            let key = market.identity.key();
            if let Some(old) = markets.get(&key) {
                ensure(
                    old.expiry_ns == market.expiry_ns && old.instruments == market.instruments,
                    "replay market identity changed",
                )?;
                market.snapshot_seen = old.snapshot_seen;
                market.gap = old.gap;
            }
            market.last_sequence = sequence;
            markets.insert(key.clone(), market);
            return Ok(Some(key));
        }
        if matches!(m.stream.as_str(), "transport_gap" | "invalid_orderbook") {
            let mut affected = None;
            for (key, market) in markets.iter_mut().filter(|(_, v)| {
                m.key == v.identity.native_market_id || v.instruments.contains(&m.key)
            }) {
                if market.identity.venue != Venue::Predict
                    || (m.stream == "transport_gap" && m.ts_init_ns < market.expiry_ns)
                {
                    market.gap = true;
                }
                market.ready = false;
                market.last_sequence = sequence;
                affected = Some(key.clone());
            }
            return Ok(affected);
        }
        return Ok(None);
    }
    let CaptureRecord::Event(e) = record else {
        return Ok(None);
    };
    let envelope = e.event.envelope();
    let found = markets.iter_mut().find(|(_, m)| {
        envelope.key == m.identity.native_market_id
            && match m.identity.venue {
                Venue::Predict => envelope.source == "predict_public",
            }
    });
    if let Some((key, market)) = found {
        market.ready = false;
        market.last_sequence = sequence;
        if let CanonicalEvent::OrderBookSnapshot(snapshot) = &e.event
            && (market.identity.venue != Venue::Predict
                || market.instruments.first() == Some(&snapshot.instrument_id))
        {
            market.snapshot_seen = true;
            if market.identity.venue == Venue::Predict && envelope.ts_init_ns <= market.start_ns {
                market.gap = false;
            }
        }
        return Ok(Some(key.clone()));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn metadata(stream: &str) -> CaptureRecord {
        CaptureRecord::Metadata(MetadataRecord {
            source: "predict_public".into(),
            stream: stream.into(),
            key: "12742".into(),
            event_id: stream.into(),
            ts_event_ns: 1,
            ts_init_ns: 1,
            server_time_source: "receive_time".into(),
            ingest_track: None,
            payload: json!({"slug":"no-time-in-this-name", "market_id":"12742", "category_id":"btc",
                "start_ns":10,"expiry_ns":910,"yes_id":"yes","no_id":"no","price_feed_id":1,
                "symbol":"btc","decimal_precision":3,"trading_enabled":true}),
        })
    }
    fn snapshot() -> CaptureRecord {
        serde_json::from_value(json!({"event":{"envelope":{"source":"predict_public","stream":"book",
            "key":"12742","event_id":"snapshot","kind":"order_book_snapshot","ts_event_ns":2,"ts_init_ns":2,
            "server_time_source":"receive_time","ingest_track":null,"source_sequence":null,"schema_version":1},
            "instrument_id":"yes","bids":[{"price":0.4,"quantity":1.0}],"asks":[{"price":0.6,"quantity":1.0}],"sequence":null},"raw_payload":{}})).unwrap()
    }

    #[test]
    fn explicit_numeric_identity_and_expiry_survive_restart() {
        let mut markets = BTreeMap::new();
        assert!(observe(&mut markets, &snapshot(), 1).unwrap().is_none());
        let key = observe(&mut markets, &metadata("market_definition"), 2)
            .unwrap()
            .unwrap();
        assert_eq!(key, "predict:56:btc-5m:12742");
        assert_eq!(markets[&key].expiry_ns, 910);
        assert_eq!(ready(&markets[&key], 2, 0, 0, 1000)["complete"], false);
        observe(&mut markets, &snapshot(), 3).unwrap();
        let encoded = serde_json::to_vec(&markets).unwrap();
        let restored: BTreeMap<String, Market> = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(ready(&restored[&key], 3, 0, 0, 1000)["complete"], true);
        assert_eq!(ready(&restored[&key], 3, 1, 0, 1000)["complete"], false);
        assert_eq!(ready(&restored[&key], 3, 0, 1, 1000)["complete"], false);
    }

    #[test]
    fn late_events_invalidate_ready_and_reconnect_keeps_historical_gap() {
        let mut markets = BTreeMap::new();
        let key = observe(&mut markets, &metadata("market_definition"), 1)
            .unwrap()
            .unwrap();
        observe(&mut markets, &snapshot(), 2).unwrap();
        markets.get_mut(&key).unwrap().ready = true;
        observe(&mut markets, &snapshot(), 3).unwrap();
        assert!(!markets[&key].ready);
        let mut gap = metadata("transport_gap");
        if let CaptureRecord::Metadata(m) = &mut gap {
            m.ts_init_ns = 20;
        }
        observe(&mut markets, &gap, 4).unwrap();
        let mut recovered = snapshot();
        if let CaptureRecord::Event(e) = &mut recovered {
            if let CanonicalEvent::OrderBookSnapshot(b) = &mut e.event {
                b.envelope.ts_init_ns = 21;
            }
        }
        observe(&mut markets, &recovered, 5).unwrap();
        assert_eq!(ready(&markets[&key], 5, 0, 0, 1000)["complete"], false);
        assert_eq!(markets[&key].last_sequence, 5);
        let mut conflict = metadata("market_definition");
        if let CaptureRecord::Metadata(m) = &mut conflict {
            m.payload["expiry_ns"] = json!(1000);
        }
        assert!(observe(&mut markets, &conflict, 6).is_err());
    }
    #[test]
    fn predict_preopen_gap_recovers_and_crossed_or_postexpiry_frames_do_not_poison_window() {
        let mut markets = BTreeMap::new();
        let key = observe(&mut markets, &metadata("market_definition"), 1)
            .unwrap()
            .unwrap();
        observe(&mut markets, &metadata("transport_gap"), 2).unwrap();
        assert!(markets[&key].gap);
        observe(&mut markets, &snapshot(), 3).unwrap();
        assert!(!markets[&key].gap);
        let mut invalid = metadata("invalid_orderbook");
        if let CaptureRecord::Metadata(m) = &mut invalid {
            m.ts_init_ns = 20;
        }
        observe(&mut markets, &invalid, 4).unwrap();
        assert!(!markets[&key].gap);
        let mut after = metadata("transport_gap");
        if let CaptureRecord::Metadata(m) = &mut after {
            m.ts_init_ns = 911;
        }
        observe(&mut markets, &after, 5).unwrap();
        assert_eq!(ready(&markets[&key], 5, 0, 0, 1000)["complete"], true);
    }
}

pub(super) fn ready(m: &Market, sequence: u64, dropped: u64, errors: u64, now: i64) -> Value {
    serde_json::json!({"schema_version":2,"kind":"capture_market_ready","market_key":m.identity.key(),"identity":m.identity,"slug":m.slug,"native_market_id":m.identity.native_market_id,
        "expiry_ns":m.expiry_ns,"timestamp_ns":now,"capture_sequence":sequence,"market_sequence":m.last_sequence,"dropped":dropped,"errors":errors,"complete":m.snapshot_seen && !m.gap && dropped==0 && errors==0,
        "snapshot_seen":m.snapshot_seen,"transport_gap":m.gap})
}
