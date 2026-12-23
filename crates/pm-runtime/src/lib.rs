mod adjustments;
pub mod auxiliary;
pub mod config;
pub mod control;
pub mod factor_models;
pub mod factors;
pub mod health;
pub mod lifecycle;
pub mod live;

pub mod models;
pub mod notifications;
mod order_telemetry;
pub mod price_to_beat;
pub mod pricing_sources;
pub mod recording;
pub mod resources;
pub mod state;
pub mod venue;
pub mod warmup;

/// Nautilus 与行情 HTTP/WS 依赖可同时启用两种 provider，必须在首次网络访问前选择。
pub fn initialize_tls() {
    // 已由宿主安装 provider 时沿用宿主选择；install_default 的 Err 只表示已安装。
    let _ = rustls::crypto::ring::default_provider().install_default();
}

mod telemetry;
