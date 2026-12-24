use crate::mapping::InstrumentMap;
use anyhow::Result;
use nautilus_model::{identifiers::InstrumentId, instruments::Instrument};
use pm_contracts::{
    BidDepth, BookFreshness, OrderBookDeltaEvent, OrderBookSnapshotEvent, OrderSide, QuoteEvent,
};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug)]
pub enum BookQuotePolicy {
    ComplementFromSource(&'static str),
    PredictOneSided,
}

#[derive(Clone, Debug, Default)]
struct Book {
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
    visible: Option<i64>,
    source: i64,
    sequence: Option<i64>,
    initialized: bool,
    sizes_known: bool,
}
impl Book {
    // Predict 派生的 NO BBO 只有一档，NO 买盘完整深度来自 YES 卖盘。
    fn bid_depth(&self, bid: f64, complement: bool) -> Option<BidDepth> {
        if !self.sizes_known || bid <= 0. {
            return None;
        }
        let mut levels = if complement {
            self.asks.iter()
        } else {
            self.bids.iter()
        };
        let mut next = || {
            if complement {
                levels
                    .next()
                    .map(|(&p, &q)| ((10000 - p) as f64 / 10000., q))
            } else {
                levels.next_back().map(|(&p, &q)| (p as f64 / 10000., q))
            }
        };
        let (price, quantity) = next()?;
        (price == bid).then(|| BidDepth {
            quantity,
            next_price: next().map(|v| v.0),
        })
    }

    fn top(&self) -> Option<(f64, f64)> {
        let bid = *self.bids.last_key_value()?.0 as f64 / 10000.0;
        let ask = *self.asks.first_key_value()?.0 as f64 / 10000.0;
        (bid <= ask).then_some((bid, ask))
    }
    fn decision_top(&self, policy: BookQuotePolicy) -> Option<(f64, f64)> {
        // MarketSnapshot 使用 0 表示缺失侧，不能把补集边界 1 当成真实卖价。
        if matches!(policy, BookQuotePolicy::PredictOneSided) && self.initialized {
            match (self.bids.last_key_value(), self.asks.first_key_value()) {
                (Some((&bid, _)), None) => return Some((bid as f64 / 10000., 0.)),
                (None, Some((&ask, _))) => return Some((0., ask as f64 / 10000.)),
                _ => {}
            }
        }
        self.top()
    }
    fn update(&mut self, side: OrderSide, price: f64, qty: f64) {
        let levels = match side {
            OrderSide::Buy => &mut self.bids,
            OrderSide::Sell => &mut self.asks,
        };
        let key = (price * 10000.0).round() as i64;
        if qty == 0.0 {
            levels.remove(&key);
        } else {
            levels.insert(key, qty);
        }
    }
}

#[derive(Clone, Debug)]
pub struct EvaluationQuote {
    pub timestamp_ns: i64,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub complete: bool,
}
#[derive(Clone, Debug, Serialize)]
pub struct NotificationBbo {
    pub source_side: &'static str,
    pub bid: f64,
    pub bid_qty: Option<f64>,
    pub ask: f64,
    pub ask_qty: Option<f64>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct BookState {
    books: BTreeMap<InstrumentId, Book>,
    last_book: Option<InstrumentId>,
    yes_clock: Option<BookFreshness>,
    pub(crate) policy: BookQuotePolicy,
}
#[derive(Default)]
pub(crate) struct BookSnapshot {
    pub(crate) yes_bid_depth: Option<BidDepth>,
    pub(crate) no_bid_depth: Option<BidDepth>,
    pub(crate) yes_bid: f64,
    pub(crate) yes_ask: f64,
    pub(crate) no_bid: f64,
    pub(crate) no_ask: f64,
    pub(crate) timestamp: i64,
    pub(crate) book_time: i64,
    pub(crate) book_source: i64,
}
impl BookState {
    pub(crate) fn latest_visible(&self) -> Option<i64> {
        self.books.values().filter_map(|b| b.visible).max()
    }

    pub(crate) fn new(policy: BookQuotePolicy) -> Self {
        Self {
            policy,
            ..Default::default()
        }
    }
    pub fn notification_bbo(&self, instruments: &InstrumentMap) -> Option<NotificationBbo> {
        let yes = self.books.get(&instruments.yes.id())?;
        let no = self.books.get(&instruments.no.id())?;
        let (book, is_yes) = if self.last_book == Some(instruments.no.id()) {
            (no, false)
        } else {
            (yes, true)
        };
        let (bid, ask) = book.top()?;
        let bid_qty = book.sizes_known.then_some(*book.bids.last_key_value()?.1);
        let ask_qty = book.sizes_known.then_some(*book.asks.first_key_value()?.1);
        Some(if is_yes {
            NotificationBbo {
                source_side: "YES",
                bid,
                bid_qty,
                ask,
                ask_qty,
            }
        } else {
            NotificationBbo {
                source_side: "NO",
                bid: ((1.0 - ask) * 1e12).round() / 1e12,
                bid_qty: ask_qty,
                ask: ((1.0 - bid) * 1e12).round() / 1e12,
                ask_qty: bid_qty,
            }
        })
    }
    pub fn evaluation_quote(&self, instruments: &InstrumentMap) -> Option<EvaluationQuote> {
        let id = instruments
            .resolve(&instruments.context.yes_instrument_id)
            .ok()?
            .0;
        let book = self.books.get(&id)?;
        let top = book.decision_top(self.policy);
        Some(EvaluationQuote {
            timestamp_ns: book.visible?,
            bid: top.map(|v| v.0).filter(|v| *v > 0.),
            ask: top.map(|v| v.1).filter(|v| *v > 0.),
            complete: book.initialized && book.top().is_some(),
        })
    }
    pub(crate) fn yes_clock(&self) -> Option<&BookFreshness> {
        self.yes_clock.as_ref()
    }
    pub(crate) fn receive_freshness(&mut self, instruments: &InstrumentMap, update: BookFreshness) {
        if self.yes_clock.as_ref().is_none_or(|old| {
            update.received_ns >= old.received_ns && update.source_ns >= old.source_ns
        }) {
            if let Some(no) = self.books.get_mut(&instruments.no.id()) {
                no.visible = Some(update.received_ns);
                no.source = update.source_ns;
            }
            self.yes_clock = Some(update);
        }
    }
    pub(crate) fn receive_quote(
        &mut self,
        instruments: &InstrumentMap,
        q: QuoteEvent,
        visible: i64,
    ) -> Result<bool> {
        let id = instruments.resolve(&q.instrument_id)?.0;
        let derived = q.envelope.source
            == match self.policy {
                BookQuotePolicy::ComplementFromSource(source) => source,
                BookQuotePolicy::PredictOneSided => "predict_public_bbo",
            };
        // NO补集已随YES直接报价同步；它不是第二条独立输入，不能重复决策。
        if derived && id == instruments.no.id() {
            return Ok(false);
        }
        let b = self.books.entry(id).or_default();
        if b.visible.is_some_and(|t| visible < t) || b.source > q.envelope.ts_event_ns {
            return Ok(false);
        }
        // 从原始簿生成的同价BBO不能抹掉真实数量、深度。
        if !derived || !b.sizes_known || b.top() != Some((q.bid, q.ask)) {
            b.bids.clear();
            b.asks.clear();
            b.update(OrderSide::Buy, q.bid, 1.0);
            b.update(OrderSide::Sell, q.ask, 1.0);
            b.sizes_known = false;
        }
        b.visible = Some(visible);
        b.source = q.envelope.ts_event_ns;
        b.initialized = true;
        self.last_book = Some(id);
        if derived {
            let (bid_qty, ask_qty, known) = (
                *b.bids.last_key_value().unwrap().1,
                *b.asks.first_key_value().unwrap().1,
                b.sizes_known,
            );
            let mut no = Book {
                visible: Some(visible),
                source: q.envelope.ts_event_ns,
                initialized: true,
                sizes_known: known,
                ..Default::default()
            };
            no.update(
                OrderSide::Buy,
                ((1.0 - q.ask) * 10000.0).round() / 10000.0,
                ask_qty,
            );
            no.update(
                OrderSide::Sell,
                ((1.0 - q.bid) * 10000.0).round() / 10000.0,
                bid_qty,
            );
            self.books.insert(instruments.no.id(), no);
        }
        Ok(true)
    }
    pub(crate) fn receive_snapshot(
        &mut self,
        instruments: &InstrumentMap,
        s: OrderBookSnapshotEvent,
        visible: i64,
    ) -> Result<bool> {
        let id = instruments.resolve(&s.instrument_id)?.0;
        instruments.outcome(id)?;
        let b = self.books.entry(id).or_default();
        if b.visible.is_some_and(|t| visible < t) || s.envelope.ts_event_ns < b.source {
            return Ok(false);
        }
        b.bids.clear();
        b.asks.clear();
        for l in s.bids {
            b.update(OrderSide::Buy, l.price, l.quantity);
        }
        for l in s.asks {
            b.update(OrderSide::Sell, l.price, l.quantity);
        }
        b.sequence = s.sequence;
        b.visible = Some(visible);
        b.source = s.envelope.ts_event_ns;
        b.initialized = true;
        b.sizes_known = true;
        self.last_book = Some(id);
        Ok(matches!(self.policy, BookQuotePolicy::PredictOneSided) && id == instruments.yes.id())
    }
    pub(crate) fn receive_delta(
        &mut self,
        instruments: &InstrumentMap,
        d: OrderBookDeltaEvent,
        visible: i64,
    ) -> Result<()> {
        let id = instruments.resolve(&d.instrument_id)?.0;
        instruments.outcome(id)?;
        let b = self.books.entry(id).or_default();
        if !b.initialized
            || b.visible.is_some_and(|t| visible < t)
            || d.envelope.ts_event_ns < b.source
            || matches!((d.sequence,b.sequence),(Some(new),Some(old)) if new<=old)
        {
            return Ok(());
        }
        b.update(d.side, d.price, d.quantity);
        b.visible = Some(visible);
        b.source = d.envelope.ts_event_ns;
        b.sequence = d.sequence.or(b.sequence);
        self.last_book = Some(id);
        Ok(())
    }
    fn book_times(&self, yes: &Book) -> (i64, i64) {
        let received = yes.visible.unwrap_or_default();
        if let Some(clock) = &self.yes_clock {
            // Predict 整簿先于同帧的时效通知到达，不能用上一帧的时钟判新簿过期。
            if matches!(self.policy, BookQuotePolicy::PredictOneSided)
                && yes.source > clock.source_ns
                && received >= clock.received_ns
            {
                return (received, yes.source);
            }
            return (clock.received_ns, clock.source_ns);
        }
        (received, yes.source)
    }

    pub(crate) fn unavailable_reason(
        &self,
        instruments: &InstrumentMap,
        now: i64,
        max_age_ns: i64,
    ) -> Option<&'static str> {
        let Some(yes) = self.books.get(&instruments.yes.id()) else {
            return Some("yes_book_missing");
        };
        if yes.decision_top(self.policy).is_none() {
            return Some("yes_book_invalid");
        }
        if self.yes_clock.as_ref().is_some_and(|clock| !clock.valid) {
            return Some("predict_book_unsynced");
        }
        let (received, source) = self.book_times(yes);
        if now.saturating_sub(received.min(source)) > max_age_ns {
            return Some("predict_book_stale");
        }
        None
    }
    pub(crate) fn snapshot(
        &self,
        instruments: &InstrumentMap,
    ) -> Result<BookSnapshot, &'static str> {
        let Some(yes) = self.books.get(&instruments.yes.id()) else {
            return Err("yes_book_missing");
        };
        let Some(no) = self.books.get(&instruments.no.id()) else {
            return Err("no_book_missing");
        };
        let Some((yes_bid, yes_ask)) = yes.decision_top(self.policy) else {
            return Err("yes_book_invalid");
        };
        let Some((no_bid, no_ask)) = no.decision_top(self.policy) else {
            return Err("no_book_invalid");
        };
        if matches!(self.policy, BookQuotePolicy::PredictOneSided)
            && (yes.source != no.source
                || (yes_bid == 0.) != (no_ask == 0.)
                || (yes_ask == 0.) != (no_bid == 0.))
        {
            return Err("predict_book_unsynced");
        }
        let (book_time, book_source) = self.book_times(yes);
        let depth = matches!(self.policy, BookQuotePolicy::PredictOneSided);
        Ok(BookSnapshot {
            yes_bid_depth: depth.then(|| yes.bid_depth(yes_bid, false)).flatten(),
            no_bid_depth: depth.then(|| yes.bid_depth(no_bid, true)).flatten(),
            yes_bid,
            yes_ask,
            no_bid,
            no_ask,
            timestamp: yes.visible.unwrap().max(no.visible.unwrap()),
            book_time,
            book_source,
        })
    }
}

impl Default for BookQuotePolicy {
    fn default() -> Self {
        Self::ComplementFromSource("predict_public_bbo")
    }
}

#[test]
fn predict_depth_preserves_both_sides_and_ignores_synthetic_bbo_sizes() {
    let mut book = Book::default();
    for (p, q) in [(0.12, 5.), (0.10, 3.)] {
        book.update(OrderSide::Buy, p, q);
    }
    book.update(OrderSide::Sell, 0.18, 6.);
    book.update(OrderSide::Sell, 0.22, 9.);
    assert_eq!(book.bid_depth(0.12, false), None);
    book.sizes_known = true;
    assert_eq!(
        book.bid_depth(0.12, false),
        Some(BidDepth {
            quantity: 5.,
            next_price: Some(0.10)
        })
    );
    assert_eq!(
        book.bid_depth(0.82, true),
        Some(BidDepth {
            quantity: 6.,
            next_price: Some(0.78)
        })
    );
    book.update(OrderSide::Sell, 0.18, 0.);
    assert_eq!(book.bid_depth(0.82, true), None);
    assert_eq!(book.bid_depth(0.78, true).unwrap().next_price, None);
}
