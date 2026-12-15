//! 监控所需的数据流描述，不包含交易所协议解析或逐事件数据。
use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct StreamDescriptor {
    pub id: String,
    pub provider: &'static str,
    pub channel: &'static str,
    pub asset: String,
    pub data_type: &'static str,
    pub display_name: String,
    pub purposes: Vec<&'static str>,
    pub time_semantics: &'static str,
    pub timestamp_precision_ns: Option<u64>,
    pub latency: Option<LatencyDescriptor>,
    pub legacy: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct LatencyDescriptor {
    /// 相对于 run 的指标路径；不能只按同名指标后缀合并。
    pub metric_path: String,
    pub description: &'static str,
}

/// 旧记录只有聚合键，无法可靠恢复资产分区，也不能补造未记录的延迟。
pub fn legacy_descriptor(key: &str) -> StreamDescriptor {
    let (provider, channel, name, semantics, precision, latency) = match key {
        "binance_spot_bbo" => (
            "Binance",
            "Binance WSS",
            "Binance · Spot BBO",
            "receive_time_only",
            None,
            None,
        ),
        "binance_spot_kline" => (
            "Binance",
            "Binance WSS / REST",
            "Binance · Spot Kline",
            "bar_open_time",
            Some(1_000_000),
            None,
        ),
        "predict_quote" => (
            "Predict",
            "Predict WSS",
            "Predict · Quote",
            "event_time",
            Some(1_000_000),
            Some("来源事件 → 本地接收"),
        ),
        "predict_book" => (
            "Predict",
            "Predict WSS",
            "Predict · Order Book",
            "event_time",
            Some(1_000_000),
            None,
        ),
        "predict_price" => (
            "Chainlink",
            "Predict WSS",
            "Chainlink · Predict",
            "publish_time",
            Some(1_000_000_000),
            None,
        ),
        _ => (
            "Unknown",
            "Unknown",
            "未识别历史数据流",
            "unknown",
            None,
            None,
        ),
    };
    StreamDescriptor {
        id: key.into(),
        provider,
        channel,
        asset: "legacy_unpartitioned".into(),
        data_type: "legacy",
        display_name: name.into(),
        purposes: vec![],
        time_semantics: semantics,
        timestamp_precision_ns: precision,
        latency: latency.map(|description| LatencyDescriptor {
            metric_path: format!("runtime/{key}_receive_latency"),
            description,
        }),
        legacy: true,
    }
}

pub fn describe_legacy_inputs(inputs: &mut serde_json::Value) {
    if let Some(streams) = inputs.as_object_mut() {
        for (key, value) in streams {
            if let Some(fields) = value.as_object_mut() {
                if !fields.contains_key("descriptor") {
                    fields.insert(
                        "descriptor".into(),
                        serde_json::to_value(legacy_descriptor(key))
                            .expect("static stream descriptor"),
                    );
                }
            }
        }
    }
}
