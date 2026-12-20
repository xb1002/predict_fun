use super::fills::{FeeAsset, FillFee};
use alloy_primitives::U256;
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use pm_contracts::{OrderEventStatus, OrderSide};
use serde::Serialize;
use serde_json::Value;
use std::time::Duration;
use tokio::{
    sync::mpsc,
    time::{Instant, timeout, timeout_at},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest, http::HeaderValue},
};

const TOPIC_PREFIX: &str = "predictWalletEvents/";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountStreamMessage {
    Event(WalletEvent),
    Connected,
    Disconnected,
    InvalidPayload,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WalletEventKind {
    OrderMarketMatchPlan,
    OrderAccepted,
    OrderNotAccepted,
    OrderExpired,
    OrderCancelled,
    OrderTransactionSubmitted,
    OrderTransactionSuccess,
    OrderTransactionFailed,
    OrderTransactionUnknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalletEvent {
    pub kind: WalletEventKind,
    pub event_id: Option<String>,
    pub order_id: Option<String>,
    pub transaction_hash: Option<String>,
    pub data: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalletSettlement {
    pub settlement_id: String,
    pub order_id: String,
    pub side: OrderSide,
    pub gross_shares: U256,
    pub fee: FillFee,
    pub price: Option<String>,
    pub status: OrderEventStatus,
    pub token_id: Option<String>,
}

impl WalletEvent {
    // WS 数量是十进制份额，订单账本和 REST 记录的是成交毛额的 wei。
    pub(super) fn cancel_quantities(&self) -> (Option<U256>, Option<U256>) {
        let details = &self.data["details"];
        (
            details["quantity"].as_str().and_then(parse_decimal_shares),
            details["quantityFilled"]
                .as_str()
                .and_then(parse_decimal_shares),
        )
    }

    pub fn execution(&self) -> Result<Option<super::settlement::Event>> {
        self.execution_with_prior(None)
    }

    pub(super) fn execution_with_prior(
        &self,
        prior: Option<&super::settlement::Entry>,
    ) -> Result<Option<super::settlement::Event>> {
        use super::settlement::{Event, Fact, Phase};
        let phase = match self.kind {
            WalletEventKind::OrderTransactionSubmitted => Phase::Provisional,
            WalletEventKind::OrderTransactionSuccess => Phase::Confirmed,
            WalletEventKind::OrderTransactionFailed => Phase::Failed,
            _ => return Ok(None),
        };
        let text = |v: &Value| {
            v.as_str()
                .map(str::to_owned)
                .context("Predict execution string missing")
        };
        let number = |v: &Value| -> Result<U256> {
            U256::from_str_radix(&text(v)?, 10).context("Predict execution integer invalid")
        };
        let side = match self.data["details"]["quoteType"].as_str() {
            Some("BID") => OrderSide::Buy,
            Some("ASK") => OrderSide::Sell,
            _ => anyhow::bail!("Predict execution side missing"),
        };
        let role = self.data["isMaker"]
            .as_bool()
            .or_else(|| prior.and_then(|e| e.fact.as_ref()).map(|f| f.is_maker));
        let fact = if phase == Phase::Failed && (self.data.get("fill").is_none() || role.is_none())
        {
            None
        } else {
            Some(Fact {
                gross: number(&self.data["fill"]["executedSizeWei"])?,
                price: number(&self.data["fill"]["executedPriceWei"])?,
                value: number(&self.data["fill"]["executedValueWei"])?,
                is_maker: role.context("Predict execution role missing")?,
            })
        };
        let fee = if phase == Phase::Confirmed {
            Some(FillFee {
                amount: number(&self.data["fee"]["amountWei"])?,
                asset: match self.data["fee"]["type"].as_str() {
                    Some("SHARES") => FeeAsset::Shares,
                    Some("COLLATERAL") => FeeAsset::Collateral,
                    _ => anyhow::bail!("Predict execution fee asset missing"),
                },
            })
        } else {
            None
        };
        Ok(Some(Event {
            source: super::settlement::Source::Stream,
            session: 0,
            timestamp_ns: self.data["timestamp"]
                .as_i64()
                .and_then(|t| t.checked_mul(1_000_000)),
            settlement_id: self
                .event_id
                .clone()
                .context("Predict settlementId missing")?,
            order_id: self
                .order_id
                .clone()
                .context("Predict execution orderId missing")?,
            order_hash: text(&self.data["orderHash"])?,
            side,
            phase,
            fact,
            fee,
        }))
    }

    pub(crate) fn parse(value: Value) -> Result<Self> {
        let event_type = value
            .get("type")
            .and_then(Value::as_str)
            .context("Predict wallet event type missing")?;
        let kind = match event_type {
            "orderAccepted" => WalletEventKind::OrderAccepted,
            "orderMarketMatchPlan" => WalletEventKind::OrderMarketMatchPlan,
            "orderNotAccepted" => WalletEventKind::OrderNotAccepted,
            "orderExpired" => WalletEventKind::OrderExpired,
            "orderCancelled" => WalletEventKind::OrderCancelled,
            "orderTransactionSubmitted" => WalletEventKind::OrderTransactionSubmitted,
            "orderTransactionSuccess" => WalletEventKind::OrderTransactionSuccess,
            "orderTransactionFailed" => WalletEventKind::OrderTransactionFailed,
            _ => WalletEventKind::OrderTransactionUnknown,
        };
        let data = value.clone();
        let event_id = value
            .get("settlementId")
            .or_else(|| value.get("eventId"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let order_id = data
            .get("orderId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let transaction_hash = data
            .get("transactionHash")
            .or_else(|| data.get("txHash"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        Ok(Self {
            kind,
            event_id,
            order_id,
            transaction_hash,
            data,
        })
    }

    pub fn is_confirmed(&self) -> bool {
        matches!(self.kind, WalletEventKind::OrderTransactionSuccess)
    }

    pub fn has_settlement_fields(&self) -> bool {
        self.settlement().is_some()
    }

    pub fn settlement(&self) -> Option<WalletSettlement> {
        if !self.is_confirmed() {
            return None;
        }
        let data = self.data.as_object()?;
        let settlement_id = self
            .event_id
            .clone()
            .or_else(|| self.transaction_hash.clone())?;
        let order_id = self.order_id.clone()?;
        let fill = data.get("fill")?.as_object()?;
        let gross = fill
            .get("executedSizeWei")
            .and_then(Value::as_str)
            .and_then(|value| U256::from_str_radix(value, 10).ok())?;
        let side = match data
            .get("details")?
            .get("quoteType")
            .and_then(Value::as_str)
        {
            Some("BID") => OrderSide::Buy,
            Some("ASK") => OrderSide::Sell,
            _ => return None,
        };
        let fee = data.get("fee")?.as_object()?;
        let fee_amount = fee
            .get("amountWei")
            .and_then(Value::as_str)
            .and_then(|value| U256::from_str_radix(value, 10).ok())?;
        let fee_asset = match fee.get("type").and_then(Value::as_str)? {
            "SHARES" => FeeAsset::Shares,
            "COLLATERAL" => FeeAsset::Collateral,
            _ => return None,
        };
        let details = data.get("details")?;
        let total = details
            .get("quantity")
            .and_then(Value::as_str)
            .and_then(parse_decimal_shares)?;
        let cumulative = details
            .get("quantityFilled")
            .and_then(Value::as_str)
            .and_then(parse_decimal_shares)?;
        let status = if cumulative >= total {
            OrderEventStatus::Filled
        } else {
            OrderEventStatus::PartiallyFilled
        };
        Some(WalletSettlement {
            settlement_id,
            order_id,
            side,
            gross_shares: gross,
            fee: FillFee {
                amount: fee_amount,
                asset: fee_asset,
            },
            price: fill
                .get("executedPriceWei")
                .and_then(Value::as_str)
                .map(str::to_owned),
            status,
            token_id: None,
        })
    }
}

fn order_observation(
    event: &WalletEvent,
    received: crate::telemetry::Stamp,
) -> Option<crate::telemetry::Fact> {
    let operation = match event.kind {
        WalletEventKind::OrderAccepted => "submit",
        WalletEventKind::OrderCancelled => "cancel",
        _ => return None,
    };
    Some(crate::telemetry::Fact {
        stage: "ws",
        venue_order_id: event.order_id.clone()?,
        client_order_id: None,
        request_id: 0,
        operation,
        stamp: received,
        status: None,
        outcome: None,
        duration_ns: None,
        local_to_post_ns: None,
    })
}

fn observe_order_event(event: &WalletEvent, received: crate::telemetry::Stamp) {
    if crate::telemetry::active() {
        if let Some(fact) = order_observation(event, received) {
            crate::telemetry::diagnostic("predict_ws", &fact.venue_order_id, "parsed");
            crate::telemetry::emit(crate::telemetry::Observation::Fact(fact));
        }
    }
}

fn parse_decimal_shares(value: &str) -> Option<U256> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if whole.is_empty()
        || whole.len() > 60
        || fraction.len() > 18
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut digits = format!("{whole}{fraction}");
    digits.extend(std::iter::repeat_n('0', 18 - fraction.len()));
    U256::from_str_radix(&digits, 10).ok()
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct SubscribeFrame {
    method: &'static str,
    #[serde(rename = "requestId")]
    request_id: u64,
    params: [String; 1],
}

pub struct AccountStream {
    receiver: mpsc::Receiver<AccountStreamMessage>,
    pending: Option<AccountStreamMessage>,
}

impl AccountStream {
    #[cfg(test)]
    pub(crate) fn mock(messages: Vec<AccountStreamMessage>) -> Self {
        let (sender, receiver) = mpsc::channel(messages.len().max(1));
        for message in messages {
            sender.try_send(message).unwrap();
        }
        Self {
            receiver,
            pending: None,
        }
    }
    pub fn spawn(url: String, api_key: Option<String>, jwt: String) -> Self {
        let (sender, receiver) = mpsc::channel(256);
        // 交易所每 15 秒发送一次心跳。
        tokio::spawn(run(url, api_key, jwt, sender, Duration::from_secs(30)));
        Self {
            receiver,
            pending: None,
        }
    }

    pub(super) async fn wait_for_message(&mut self) {
        if self.pending.is_none() {
            self.pending = self.receiver.recv().await;
            if self.pending.is_none() {
                std::future::pending::<()>().await;
            }
        }
    }

    pub fn drain(&mut self) -> Vec<AccountStreamMessage> {
        let mut messages = Vec::new();
        messages.extend(self.pending.take());
        while let Ok(message) = self.receiver.try_recv() {
            messages.push(message);
        }
        messages
    }
}

async fn run(
    url: String,
    api_key: Option<String>,
    jwt: String,
    sender: mpsc::Sender<AccountStreamMessage>,
    heartbeat_timeout: Duration,
) {
    const HANDSHAKE: Duration = Duration::from_secs(10);
    let topic = format!("{TOPIC_PREFIX}{jwt}");
    let mut backoff = Duration::from_millis(250);
    loop {
        let mut request = match url.clone().into_client_request() {
            Ok(request) => request,
            Err(_) => return,
        };
        if let Some(key) = api_key.as_deref() {
            let Ok(value) = HeaderValue::from_str(key) else {
                return;
            };
            request.headers_mut().insert("x-api-key", value);
        }
        let connected = timeout(HANDSHAKE, connect_async(request)).await;
        let Ok(Ok((mut socket, _))) = connected else {
            if sender
                .send(AccountStreamMessage::Disconnected)
                .await
                .is_err()
            {
                return;
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(10));
            continue;
        };
        let frame = SubscribeFrame {
            method: "subscribe",
            request_id: 1,
            params: [topic.clone()],
        };
        let mut deadline = Instant::now() + HANDSHAKE;
        let subscribe = Message::Text(
            serde_json::to_string(&frame)
                .expect("subscription frame is serializable")
                .into(),
        );
        if !matches!(
            timeout_at(deadline, socket.send(subscribe)).await,
            Ok(Ok(()))
        ) {
            let _ = sender.send(AccountStreamMessage::Disconnected).await;
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(10));
            continue;
        }
        let mut acknowledged = false;
        // 普通业务回报和 Ping 不能延长订阅或心跳截止时间。
        while Instant::now() < deadline {
            let message = tokio::select! {
                _=sender.closed()=>return,
                message=timeout_at(deadline,socket.next())=>message,
            };
            let Ok(Some(Ok(message))) = message else {
                break;
            };
            let received = crate::telemetry::Stamp::now();
            match message {
                Message::Text(text) => {
                    if pm_market_data::sources::predict::reconnect_notice(&text) {
                        break;
                    }
                    let Ok(value) = serde_json::from_str::<Value>(&text) else {
                        let _ = sender.send(AccountStreamMessage::InvalidPayload).await;
                        break;
                    };
                    if value.get("type").and_then(Value::as_str) == Some("R") {
                        if value.get("requestId").and_then(Value::as_u64) == Some(1)
                            && value.get("success").and_then(Value::as_bool) == Some(true)
                        {
                            if acknowledged {
                                continue;
                            }
                            acknowledged = true;
                            backoff = Duration::from_millis(250);
                            deadline = Instant::now() + heartbeat_timeout;
                            if sender.send(AccountStreamMessage::Connected).await.is_err() {
                                return;
                            }
                        } else if value.get("requestId").and_then(Value::as_u64) == Some(1) {
                            break;
                        }
                        continue;
                    }
                    if value.get("type").and_then(Value::as_str) == Some("M")
                        && value.get("topic").and_then(Value::as_str) == Some("heartbeat")
                    {
                        let heartbeat = serde_json::json!({
                            "method": "heartbeat",
                            "data": value["data"]
                        });
                        let next = Instant::now() + heartbeat_timeout;
                        if value["data"].is_null()
                            || !matches!(
                                timeout_at(
                                    deadline,
                                    socket.send(Message::Text(heartbeat.to_string().into()))
                                )
                                .await,
                                Ok(Ok(()))
                            )
                        {
                            break;
                        }
                        if acknowledged {
                            deadline = next;
                        }
                        continue;
                    }
                    if value.get("type").and_then(Value::as_str) != Some("M")
                        || value.get("topic").and_then(Value::as_str) != Some(topic.as_str())
                    {
                        continue;
                    }
                    match WalletEvent::parse(value["data"].clone()) {
                        Ok(event) => {
                            observe_order_event(&event, received);
                            if sender
                                .send(AccountStreamMessage::Event(event))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                        Err(_) => {
                            if sender
                                .send(AccountStreamMessage::InvalidPayload)
                                .await
                                .is_err()
                            {
                                return;
                            }
                            break;
                        }
                    }
                }
                Message::Ping(payload) => {
                    if !matches!(
                        timeout_at(deadline, socket.send(Message::Pong(payload))).await,
                        Ok(Ok(()))
                    ) {
                        break;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        if sender
            .send(AccountStreamMessage::Disconnected)
            .await
            .is_err()
        {
            return;
        }
        if !acknowledged {
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(10));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        extract::ws::{Message as AxumMessage, WebSocket, WebSocketUpgrade},
        routing::get,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[test]
    fn parses_lifecycle_without_exposing_credentials() {
        let event = WalletEvent::parse(
            serde_json::from_str(include_str!(
                "../../../tests/fixtures/predict/account_events/success.json"
            ))
            .unwrap(),
        )
        .unwrap();
        assert!(event.is_confirmed());
        assert!(event.has_settlement_fields());
        assert_eq!(event.settlement().unwrap().side, OrderSide::Buy);
        assert_eq!(event.order_id.as_deref(), Some("order-1"));
        assert!(!format!("{event:?}").contains("jwt-secret"));
    }

    #[test]
    fn passive_order_observation_uses_receive_stamp_without_private_payload() {
        let received = crate::telemetry::Stamp {
            wall_ns: 10,
            mono_ns: 20,
        };
        let event = WalletEvent::parse(
            serde_json::json!({"type":"orderAccepted","orderId":"o-1","private":"secret"}),
        )
        .unwrap();
        let fact = order_observation(&event, received).unwrap();
        assert_eq!(fact.operation, "submit");
        assert_eq!(fact.stamp.mono_ns, 20);
        let text = serde_json::to_string(&fact).unwrap();
        assert!(!text.contains("secret"));
        assert!(!text.contains("private"));
        let event =
            WalletEvent::parse(serde_json::json!({"type":"orderCancelled","orderId":"o-1"}))
                .unwrap();
        assert_eq!(
            order_observation(&event, received).unwrap().operation,
            "cancel"
        );
        let event = WalletEvent::parse(
            serde_json::json!({"type":"orderTransactionSuccess","orderId":"o-1"}),
        )
        .unwrap();
        assert!(order_observation(&event, received).is_none());
    }

    #[test]
    fn unknown_events_are_not_confirmed() {
        let event = WalletEvent::parse(
            serde_json::from_str(include_str!(
                "../../../tests/fixtures/predict/account_events/unknown.json"
            ))
            .unwrap(),
        )
        .unwrap();
        assert!(!event.is_confirmed());
        assert!(matches!(
            event.kind,
            WalletEventKind::OrderTransactionUnknown
        ));
    }

    #[tokio::test]
    async fn missing_heartbeat_forces_disconnect_and_fresh_subscription() {
        let app = Router::new().route(
            "/ws",
            get(|upgrade: WebSocketUpgrade| async move {
                upgrade.on_upgrade(|mut socket| async move {
                    socket.recv().await.unwrap().unwrap();
                    socket
                        .send(AxumMessage::Text(
                            r#"{"type":"R","requestId":1,"success":true}"#.into(),
                        ))
                        .await
                        .unwrap();
                    // 仍有其他消息到达，但服务端没有发心跳也没有关闭连接。
                    while socket
                        .send(AxumMessage::Text(r#"{"type":"M","topic":"other"}"#.into()))
                        .await
                        .is_ok()
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (tx, mut rx) = mpsc::channel(8);
        let client = tokio::spawn(run(
            url,
            None,
            "fixture".into(),
            tx,
            Duration::from_millis(100),
        ));
        use AccountStreamMessage::{Connected, Disconnected};
        for expected in [Connected, Disconnected, Connected] {
            assert_eq!(
                timeout(Duration::from_secs(2), rx.recv()).await.unwrap(),
                Some(expected)
            );
        }
        client.abort();
        server.abort();
    }

    #[tokio::test]
    async fn reconnects_and_resubscribes_without_logging_credentials() {
        let connections = Arc::new(AtomicUsize::new(0));
        let seen_topic = Arc::new(tokio::sync::Mutex::new(String::new()));
        let seen_api_key = Arc::new(tokio::sync::Mutex::new(String::new()));
        let heartbeats = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route(
            "/ws",
            get({
                let connections = connections.clone();
                let seen_topic = seen_topic.clone();
                let seen_api_key = seen_api_key.clone();
                let heartbeats = heartbeats.clone();
                move |headers: axum::http::HeaderMap, upgrade: WebSocketUpgrade| {
                    let connections = connections.clone();
                    let seen_topic = seen_topic.clone();
                    let seen_api_key = seen_api_key.clone();
                    let heartbeats = heartbeats.clone();
                    async move {
                        *seen_api_key.lock().await = headers
                            .get("x-api-key")
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or_default()
                            .to_owned();
                        upgrade.on_upgrade(move |socket| {
                            handle_socket(socket, connections, seen_topic, heartbeats)
                        })
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut stream = AccountStream::spawn(
            format!("ws://{address}/ws"),
            Some("api-key-secret".into()),
            "jwt-secret".into(),
        );
        let mut connected = 0;
        let mut events = 0;
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            for message in stream.drain() {
                match message {
                    AccountStreamMessage::Connected => connected += 1,
                    AccountStreamMessage::Event(_) => events += 1,
                    _ => {}
                }
            }
            if connected >= 3 {
                break;
            }
        }
        assert!(connected >= 3);
        assert!(events > 0);
        assert_eq!(&*seen_topic.lock().await, "predictWalletEvents/jwt-secret");
        assert_eq!(&*seen_api_key.lock().await, "api-key-secret");
        assert!(heartbeats.load(Ordering::SeqCst) >= 1);
        server.abort();
    }

    async fn handle_socket(
        mut socket: WebSocket,
        connections: Arc<AtomicUsize>,
        seen_topic: Arc<tokio::sync::Mutex<String>>,
        heartbeats: Arc<AtomicUsize>,
    ) {
        let connection = connections.fetch_add(1, Ordering::SeqCst);
        if let Some(Ok(AxumMessage::Text(frame))) = socket.recv().await {
            let value: Value = serde_json::from_str(&frame).unwrap();
            *seen_topic.lock().await = value["params"][0].as_str().unwrap().into();
            socket
                .send(AxumMessage::Text(
                    serde_json::json!({"type":"R","requestId":1,"success":true})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            socket
                .send(AxumMessage::Text(
                    serde_json::json!({"type":"M","topic":"heartbeat","data":{"timestamp":123}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            if let Some(Ok(AxumMessage::Text(pong))) = socket.recv().await {
                let pong: Value = serde_json::from_str(&pong).unwrap();
                if pong["method"] == "heartbeat" && pong["data"]["timestamp"] == 123 {
                    heartbeats.fetch_add(1, Ordering::SeqCst);
                }
            }
            socket
                .send(AxumMessage::Text(
                    serde_json::json!({"type":"M","topic":"predictWalletEvents/jwt-secret","data":{"type":"orderTransactionSuccess","settlementId":"s-1","orderId":"o-1","details":{"quoteType":"BID","quantity":"1","quantityFilled":"1"},"fill":{"executedSizeWei":"1","executedPriceWei":"1"},"fee":{"amountWei":"0","type":"COLLATERAL"}}}).to_string().into(),
                ))
                .await
                .unwrap();
        }
        if connection == 0 {
            socket.send(AxumMessage::Text(
                serde_json::json!({"type":"M","topic":"system","data":{"event":"reconnect","reason":"server_shutdown"}}).to_string().into(),
            )).await.unwrap();
            // 服务端尚未断开时，客户端应主动建立下一条连接。
            let _ = socket.recv().await;
        } else if connection == 1 {
            socket.send(AxumMessage::Close(None)).await.ok();
        }
    }
}
