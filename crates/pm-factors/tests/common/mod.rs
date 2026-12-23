#![allow(dead_code)]
use pm_contracts::*;
use pm_factors::{engine::FactorEngine, *};
use std::collections::BTreeMap;
pub const MS: i64 = 1_000_000;
pub fn key(kind: InputKind) -> InputKey {
    InputKey {
        source: match kind {
            InputKind::Trade => "binance_trade",
            InputKind::Bar => "binance",
            _ => "binance_depth",
        }
        .into(),
        instrument: "BTCUSDT.BINANCE".into(),
        kind,
        period_ns: (kind == InputKind::Bar).then_some(1_000_000_000),
    }
}
pub fn env(kind: EventKind, t: i64, id: u64, source: &str) -> EventEnvelope {
    EventEnvelope {
        source: source.into(),
        stream: "fixture".into(),
        key: "btcusdt".into(),
        event_id: id.to_string(),
        kind,
        ts_event_ns: t,
        ts_init_ns: t,
        server_time_source: "server".into(),
        ingest_track: None,
        source_sequence: Some(id.to_string()),
        schema_version: 1,
    }
}
pub fn bbo(ms: i64, id: u64, b: f64, a: f64) -> FactorRecord {
    let key = key(InputKind::Bbo);
    FactorRecord {
        event: CanonicalEvent::Quote(QuoteEvent {
            envelope: env(EventKind::Quote, ms * MS, id, &key.source),
            instrument_id: key.instrument.clone(),
            bid: 100.0,
            ask: 101.0,
            obi: None,
            total_qty: None,
        }),
        key,
        source_time_ns: ms * MS,
        time_basis: TimeBasis::Server,
        epoch: 1,
        sequence: Some(id),
        bid_size: Some(b),
        ask_size: Some(a),
        book_batch: None,
    }
}
pub fn trade(ms: i64, id: u64, quantity: f64) -> FactorRecord {
    let key = key(InputKind::Trade);
    FactorRecord {
        event: CanonicalEvent::Trade(TradeEvent {
            envelope: env(EventKind::Trade, ms * MS, id, &key.source),
            instrument_id: key.instrument.clone(),
            outcome: Outcome::Yes,
            aggressor_side: if quantity > 0.0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            price: 100.0,
            quantity: quantity.abs(),
        }),
        key,
        source_time_ns: ms * MS,
        time_basis: TimeBasis::Server,
        epoch: 1,
        sequence: Some(id),
        bid_size: None,
        ask_size: None,
        book_batch: None,
    }
}
pub fn bar(seconds: i64, id: u64, price: f64) -> FactorRecord {
    let key = key(InputKind::Bar);
    FactorRecord {
        event: CanonicalEvent::Bar(BarEvent {
            envelope: env(EventKind::Bar, seconds * 1_000_000_000, id, &key.source),
            instrument_id: key.instrument.clone(),
            open_price: price,
            volume: 1.0,
            close_price: Some(price),
            high_price: Some(price),
            low_price: Some(price),

            range_sq: None,
            trades: None,
            taker_buy_volume: None,
        }),
        key,
        source_time_ns: (seconds + 1) * 1_000_000_000,
        time_basis: TimeBasis::Server,
        epoch: 1,
        sequence: Some(id),
        bid_size: None,
        ask_size: None,
        book_batch: None,
    }
}
pub fn definition(id: &str, version: &str, kind: InputKind, window: Window) -> FactorDefinition {
    FactorDefinition {
        id: id.into(),
        version: version.into(),
        parameters: BTreeMap::new(),
        inputs: vec![InputRequirement {
            key: key(kind),
            window,
            sampling: None,
            depth: if kind == InputKind::Bbo { 1 } else { 0 },
            require_sizes: kind == InputKind::Bbo,
        }],
        compute: ComputeMode::Tick,
        warmup_ns: 0,
        repair_horizon_ns: 10_000 * MS,
        max_age_ns: 10_000 * MS,
    }
}
pub fn plan(defs: Vec<FactorDefinition>) -> CompiledPlan {
    let caps = defs
        .iter()
        .flat_map(|d| d.inputs.iter())
        .map(|i| {
            (
                i.key.clone(),
                InputCapability {
                    server_time: true,
                    sizes: true,
                    depth: 5000,
                },
            )
        })
        .collect();
    CompiledPlan::compile(defs, &caps).unwrap()
}
pub fn engine(defs: Vec<FactorDefinition>) -> FactorEngine {
    let p = plan(defs);
    let factors = builtin::implementations(&p).unwrap();
    FactorEngine::new(p, factors, 10000, "test-run".into()).unwrap()
}
pub fn push(e: &mut FactorEngine, r: FactorRecord) {
    e.ingest(&FactorInput::Append(vec![r])).unwrap();
    drain(e);
}
pub fn drain(e: &mut FactorEngine) {
    let mut n = 0;
    while e.pending() {
        e.advance(100_000 * MS, 7);
        n += 1;
        assert!(n < 20000);
    }
}
