//! 接入层负责来源身份与时间语义；共用统计不识别交易所协议。
use crate::LiveConfig;
use pm_contracts::{
    CanonicalEvent, EventKind,
    input_health::{LatencyDescriptor, StreamDescriptor},
};

#[derive(Clone)]
pub struct StreamBinding {
    pub descriptor: StreamDescriptor,
    sources: &'static [&'static str],
    streams: &'static [&'static str],
    kinds: &'static [EventKind],
    pub source_time: Option<&'static str>,
    pub complement_prefix: Option<&'static str>,
    pub gap_interval_ns: Option<i64>,
    pub backfill_source: Option<&'static str>,
    latency_instrument_suffix: Option<&'static str>,
}
impl StreamBinding {
    /// 派生事件仍计入新鲜度，延迟只从原始一侧采样，不增加逐快照去重状态。
    pub fn samples_latency(&self, event: &CanonicalEvent) -> bool {
        if self
            .complement_prefix
            .is_some_and(|prefix| event.envelope().event_id.starts_with(prefix))
        {
            return false;
        }
        self.latency_instrument_suffix.is_none_or(|suffix| {
            matches!(event, CanonicalEvent::OrderBookSnapshot(book)
                if book.instrument_id.ends_with(suffix))
        })
    }

    pub fn matches(&self, event: &CanonicalEvent) -> bool {
        let e = event.envelope();
        if !self.sources.contains(&e.source.as_str())
            || !self.streams.contains(&e.stream.as_str())
            || !self.kinds.contains(&e.kind)
        {
            return false;
        }
        let asset = &self.descriptor.asset;
        // Predict 公开协议当前固定为 BTC，合约 instrument_id 不包含资产。
        if self.sources.contains(&"predict_public_bbo")
            || matches!(event, CanonicalEvent::OrderBookSnapshot(_))
                && self.sources.contains(&"predict_public")
        {
            return asset == "btcusdt";
        }
        match event {
            CanonicalEvent::Quote(q) => q
                .instrument_id
                .strip_suffix(".BINANCE")
                .unwrap_or(&q.instrument_id)
                .eq_ignore_ascii_case(asset),
            CanonicalEvent::Bar(b) => b
                .instrument_id
                .strip_suffix(".BINANCE")
                .unwrap_or(&b.instrument_id)
                .eq_ignore_ascii_case(asset),
            CanonicalEvent::OraclePrice(o) => o.symbol.eq_ignore_ascii_case(asset),
            _ => false,
        }
    }
}

struct Source {
    provider: &'static str,
    channel: &'static str,
    sources: &'static [&'static str],
}
const BINANCE: Source = Source {
    provider: "Binance",
    channel: "Binance WSS / REST",
    sources: &["binance", "binance_rest"],
};
const PREDICT: Source = Source {
    provider: "Predict",
    channel: "Predict WSS",
    sources: &["predict_public"],
};

fn binding(
    key: &str,
    asset: &str,
    source: &Source,
    stream: &'static str,
    kind: EventKind,
    name: &str,
    purposes: &[&'static str],
) -> StreamBinding {
    let asset = asset.to_ascii_lowercase();
    let id = format!("{key}:{asset}");
    let kinds: &'static [EventKind] = match kind {
        EventKind::Quote => &[EventKind::Quote],
        EventKind::Bar => &[EventKind::Bar],
        EventKind::OraclePrice => &[EventKind::OraclePrice],
        EventKind::OrderBookSnapshot => &[EventKind::OrderBookSnapshot, EventKind::OrderBookDelta],
        EventKind::Trade => &[EventKind::Trade],
        EventKind::MarketResolved => &[EventKind::MarketResolved],
        _ => unreachable!(),
    };
    let streams: &'static [&'static str] = match stream {
        "bbo" => &["bbo"],
        "kline_1s" => &["kline_1s", "kline_1s_backfill"],
        "quote" => &["quote"],
        "orderbook" => &["orderbook"],
        "chainlink" => &["chainlink"],
        _ => unreachable!(),
    };
    StreamBinding {
        descriptor: StreamDescriptor {
            id,
            provider: source.provider,
            channel: source.channel,
            asset: asset.clone(),
            data_type: stream,
            display_name: format!("{name} · {}", asset.to_ascii_uppercase()),
            purposes: purposes.to_vec(),
            time_semantics: "receive_time_only",
            timestamp_precision_ns: None,
            latency: None,
            legacy: false,
        },
        sources: source.sources,
        streams,
        kinds,
        source_time: None,
        complement_prefix: None,
        gap_interval_ns: None,
        backfill_source: None,
        latency_instrument_suffix: None,
    }
}
fn with_time(
    mut b: StreamBinding,
    source_time: &'static str,
    semantics: &'static str,
    precision: u64,
    description: &'static str,
) -> StreamBinding {
    b.source_time = Some(source_time);
    b.descriptor.time_semantics = semantics;
    b.descriptor.timestamp_precision_ns = Some(precision);
    b.descriptor.latency = Some(LatencyDescriptor {
        metric_path: format!("input:{}/receive_latency", b.descriptor.id),
        description,
    });
    b
}
impl LiveConfig {
    /// 启动时登记有界集合，不按 slug、订单或到达报文增长。
    pub fn input_health_bindings(&self) -> Vec<StreamBinding> {
        use EventKind::*;
        let mut out = Vec::new();
        if let Some(c) = &self.binance
            && c.enabled
        {
            for asset in &c.symbols {
                let mut bbo = binding(
                    "binance_spot_bbo",
                    asset,
                    &BINANCE,
                    "bbo",
                    Quote,
                    "Binance · Spot BBO",
                    &["pricing"],
                );
                bbo.descriptor.channel = "Binance WSS";
                out.push(bbo);
                let mut b = binding(
                    "binance_spot_kline",
                    asset,
                    &BINANCE,
                    "kline_1s",
                    Bar,
                    "Binance · Spot Kline",
                    &["model_history"],
                );
                b.descriptor.time_semantics = "bar_open_time";
                b.descriptor.timestamp_precision_ns = Some(1_000_000);
                b.gap_interval_ns = Some(1_000_000_000);
                b.backfill_source = Some("binance_rest");
                out.push(b);
            }
        }
        if self.predict_public.as_ref().is_some_and(|c| c.enabled) {
            let mut q = with_time(
                binding(
                    "predict_quote",
                    "btcusdt",
                    &PREDICT,
                    "quote",
                    Quote,
                    "Predict · Quote",
                    &["market_quotes"],
                ),
                "predict_update_timestamp_ms",
                "event_time",
                1_000_000,
                "来源事件 → 本地接收",
            );
            q.sources = &["predict_public_bbo"];
            q.complement_prefix = Some("predict_public_bbo:complement:");
            out.push(q);
            let mut book = with_time(
                binding(
                    "predict_book",
                    "btcusdt",
                    &PREDICT,
                    "orderbook",
                    OrderBookSnapshot,
                    "Predict · Order Book",
                    &["market_quotes"],
                ),
                "predict_update_timestamp_ms",
                "event_time",
                1_000_000,
                "盘口更新时间 → 本地接收 · 每个原始快照采样一次",
            );
            // 协议以原始 YES 盘口生成互补 NO 盘口；两者保留原有事件身份。
            book.latency_instrument_suffix = Some("-yes");
            out.push(book);
            let mut oracle = with_time(
                binding(
                    "predict_chainlink",
                    "btcusdt",
                    &PREDICT,
                    "chainlink",
                    OraclePrice,
                    "Chainlink · Predict",
                    &["market_baseline", "model_prefix", "settlement"],
                ),
                "chainlink_publish_time",
                "publish_time",
                1_000_000_000,
                "发布时间 → 本地接收 · 秒级时间戳，含分发与时钟差",
            );
            oracle.descriptor.provider = "Chainlink";
            out.push(oracle);
        }
        out.sort_by(|a, b| a.descriptor.id.cmp(&b.descriptor.id));
        out.dedup_by(|a, b| a.descriptor.id == b.descriptor.id);
        out
    }
}
