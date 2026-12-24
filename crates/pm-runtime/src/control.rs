use crate::config::RuntimeConfig;
use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::get,
};
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::sync::oneshot;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    pub bind: SocketAddr,
    pub token_file: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monitor_timeout_seconds: Option<std::num::NonZeroU64>,
}
#[derive(Debug)]
pub enum Command {
    Status(oneshot::Sender<pm_control::Snapshot>),
    Maintenance {
        heartbeat: Option<std::time::Instant>,
        reply: oneshot::Sender<pm_control::MaintenanceSnapshot>,
    },
    Update(pm_control::Update, oneshot::Sender<pm_control::Reply>),
}

pub fn restore(config: &mut RuntimeConfig) -> Result<Option<pm_control::Settings>> {
    config.validate_venue(false)?;
    let Some(directory) = &config.state_dir else {
        return Ok(None);
    };
    let mut saved = pm_control::latest(&directory.join("control"))?;
    if let Some(saved) = &mut saved {
        ensure!(
            saved.trader_id == config.trader_id
                && saved.symbol == config.symbol
                && (saved.strategy_name == config.strategy_name || saved.restart_source.is_some()),
            "保存的控制配置属于不同运行实例"
        );
        ensure!(
            !saved.order_submission_enabled || config.execution_available(),
            "恢复真实发单配置需要执行客户端"
        );
        config.strategy_name = saved.strategy_name.clone();
        config.strategy = saved.strategy.clone();
        config.order_submission_enabled = saved.order_submission_enabled;
        config.validate_venue(false)?;
        let gtc = saved.gtc.get_or_insert(pm_control::GtcSettings {
            cancel_mode: config.gtc_cancel_mode,
            cancel_after_ms: config.gtc_cancel_after_ms,
            cancel_retry_interval_ms: config.gtc_cancel_retry_interval_ms,
        });
        config.gtc_cancel_mode = gtc.cancel_mode;
        config.gtc_cancel_after_ms = gtc.cancel_after_ms;
        config.gtc_cancel_retry_interval_ms = gtc.cancel_retry_interval_ms;
    }
    Ok(saved)
}
#[derive(Clone)]
struct Service {
    sender: Sender,
    token: Arc<String>,
}
pub fn checkpoint_compatible(config: &RuntimeConfig, saved: &serde_json::Value) -> Result<bool> {
    let current = pm_control::canonical(&config.strategy_name, config.strategy.clone())?;
    if pm_control::canonical(&config.strategy_name, saved.clone())? == current {
        return Ok(true);
    }
    let persisted = config
        .state_dir
        .as_ref()
        .map(|d| pm_control::latest(&d.join("control")))
        .transpose()?
        .flatten();
    Ok(persisted.is_some_and(|p| {
        p.trader_id == config.trader_id
            && p.symbol == config.symbol
            && p.strategy_name == config.strategy_name
            && p.strategy == current
    }))
}
fn authorize(headers: &HeaderMap, token: &str) -> Result<(), StatusCode> {
    if headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        == Some(token)
    {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}
async fn status(
    State(s): State<Service>,
    headers: HeaderMap,
) -> Result<Json<pm_control::Snapshot>, StatusCode> {
    authorize(&headers, &s.token)?;
    let (tx, rx) = oneshot::channel();
    s.sender
        .send(Command::Status(tx))
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(
        tokio::time::timeout(std::time::Duration::from_secs(5), rx)
            .await
            .map_err(|_| StatusCode::GATEWAY_TIMEOUT)?
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?,
    ))
}
async fn update(
    State(s): State<Service>,
    headers: HeaderMap,
    Json(value): Json<pm_control::Update>,
) -> Result<Json<pm_control::Reply>, StatusCode> {
    authorize(&headers, &s.token)?;
    let (tx, rx) = oneshot::channel();
    s.sender
        .send(Command::Update(value, tx))
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(
        tokio::time::timeout(std::time::Duration::from_secs(10), rx)
            .await
            .map_err(|_| StatusCode::GATEWAY_TIMEOUT)?
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?,
    ))
}
async fn maintenance(
    State(s): State<Service>,
    headers: HeaderMap,
    method: axum::http::Method,
) -> Result<Json<pm_control::MaintenanceSnapshot>, StatusCode> {
    authorize(&headers, &s.token)?;
    let (tx, rx) = oneshot::channel();
    s.sender
        .send(Command::Maintenance {
            heartbeat: (method == axum::http::Method::POST).then(std::time::Instant::now),
            reply: tx,
        })
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(
        tokio::time::timeout(std::time::Duration::from_secs(5), rx)
            .await
            .map_err(|_| StatusCode::GATEWAY_TIMEOUT)?
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?,
    ))
}
pub async fn serve(
    config: &Config,
    sender: Sender,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    ensure!(
        config.bind.ip().is_loopback(),
        "内部控制接口必须绑定 loopback"
    );
    pm_control::create_token(&config.token_file)?;
    let service = Service {
        sender,
        token: Arc::new(pm_control::token(&config.token_file)?),
    };
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    let router = Router::new()
        .route("/status", get(status))
        .route("/maintenance", get(maintenance))
        .route("/heartbeat", axum::routing::post(maintenance))
        .route("/update", axum::routing::post(update))
        .layer(axum::extract::DefaultBodyLimit::max(16 * 1024))
        .with_state(service);
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = stop.changed().await;
        })
        .await?;
    Ok(())
}

type Sender = tokio::sync::mpsc::Sender<Command>;
