use crate::sources::order_book::OrderBooks;
use crate::{
    LiveDataFeed, MetadataRecord, Result,
    capture::CaptureWorker,
    closed_klines::ClosedKlines,
    config::LiveConfig,
    reconnect::{self, ConnectionConfig, RawMessage, TrackHandle, TrackSettings},
    sources::binance,
    time,
};
use futures_util::FutureExt;
use pm_contracts::CanonicalEvent;
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle};

mod factor_startup;
mod predict;
mod prices;
mod startup;
mod subscriptions;

pub struct MarketDataApplication {
    pub feed: LiveDataFeed,
    pub factors: crate::factor_feed::FactorFeed,
    pub predict_market_updates: watch::Receiver<Vec<crate::sources::predict::PredictMarket>>,
    pub tracks: Vec<TrackHandle>,
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<Result<()>>>,
    capture: Option<CaptureWorker>,
    last_kline: ClosedKlines,
    failure: Arc<Mutex<Option<String>>>,
    pub ingestion: crate::ingestion::Ingestion,
    predict_rest: Option<predict::polling::Monitor>,
}
impl MarketDataApplication {
    /// 运行层按 failure poll 检查；不能等待统计窗口或 close 才发现历史线程退出。
    pub fn failed(&self) -> Option<String> {
        let mut failure = self.failure.lock().expect("market data failure lock");
        if failure.is_none()
            && !*self.stop.borrow()
            && self
                .capture
                .as_ref()
                .is_some_and(CaptureWorker::is_finished)
        {
            *failure = Some("采集线程在关闭前退出，必须检查磁盘和采集错误".into());
        }
        if failure.is_none()
            && !*self.stop.borrow()
            && let Some(index) = self.tasks.iter().position(JoinHandle::is_finished)
        {
            *failure = Some(format!("行情后台任务 {index} 在关闭前退出"));
        }
        failure.clone()
    }

    pub fn health(&self) -> serde_json::Value {
        use std::sync::atomic::Ordering;
        let now = time::now_ns();
        let tracks: Vec<_> = self.tracks.iter().map(|track| {
            let m = &track.metrics;
            let disconnected = m.disconnected_at_ns.load(Ordering::Relaxed);
            serde_json::json!({"name":track.name,"connected":m.connected.load(Ordering::Relaxed),
                "connections":m.connections.load(Ordering::Relaxed),"reconnects":m.reconnects.load(Ordering::Relaxed),
                "received":m.received.load(Ordering::Relaxed),"processed":m.processed.load(Ordering::Relaxed),
                "errors":m.errors.load(Ordering::Relaxed),"overflows":m.overflows.load(Ordering::Relaxed),
                "last_received_ns":m.last_received_ns.load(Ordering::Relaxed),
                "disconnected_ns":if disconnected > 0 { Some(now.saturating_sub(disconnected).max(0)) } else { None },
                "last_recovery_ns":m.last_recovery_ns.load(Ordering::Relaxed),
                "raw_queue_wait":m.raw_queue_wait.snapshot(),"raw_handler":m.raw_handler.snapshot(),
                "reconnect_diagnostics":m.reconnect_health(),
                "queued_bytes":m.queued_bytes.load(Ordering::Relaxed),"queue_high_water_bytes":m.queue_high_water_bytes.load(Ordering::Relaxed)})
        }).collect();
        let partitions: Vec<_> = self
            .ingestion
            .metrics()
            .into_iter()
            .map(
                |(partition, metrics)| serde_json::json!({"partition":partition,"metrics":metrics}),
            )
            .collect();
        serde_json::json!({"predict_rest":self.predict_rest.as_ref().map(|h| h.lock().unwrap().snapshot()),"feed":self.feed.metrics(),"tracks":tracks,"ingestion":partitions,
            "closed_klines":self.last_kline.health(),"fatal_error":self.failed()})
    }
    pub async fn start(config: LiveConfig) -> Result<Self> {
        Self::start_with_seed(config, HashMap::new()).await
    }
    pub async fn start_with_seed(
        config: LiveConfig,
        last_closed_klines: HashMap<String, i64>,
    ) -> Result<Self> {
        Self::start_with_factors(
            config,
            last_closed_klines,
            crate::factor_sources::FactorSourcePlan::default(),
            crate::factor_feed::FactorFeed::default(),
        )
        .await
    }
    pub async fn start_with_factors(
        config: LiveConfig,
        last_closed_klines: HashMap<String, i64>,
        factor_plan: crate::factor_sources::FactorSourcePlan,
        factors: crate::factor_feed::FactorFeed,
    ) -> Result<Self> {
        config.validate()?;
        let requirements = config.data_requirements();
        let factor_bars = factor_plan
            .inputs
            .iter()
            .any(|k| k.kind == pm_contracts::factors::InputKind::Bar);
        let capture = if config.capture.enabled {
            Some(CaptureWorker::start(
                config.data_dir.clone(),
                config.capture.clone(),
            )?)
        } else {
            None
        };
        let feed = LiveDataFeed::new(10_000, capture.as_ref().map(|c| c.sender.clone()))?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        let (stop, _) = watch::channel(false);
        let (predict_tx, predict_market_updates) = watch::channel(vec![]);
        let mut app = Self {
            feed,
            factors,
            predict_market_updates,
            tracks: vec![],
            stop,
            tasks: vec![],
            capture,
            last_kline: ClosedKlines::new(last_closed_klines),
            failure: Arc::new(Mutex::new(None)),
            ingestion: crate::ingestion::Ingestion::default(),
            predict_rest: None,
        };
        app.tasks.push(tokio::spawn(
            app.ingestion.clone().run_cleanup(app.stop.subscribe()),
        ));
        if !factor_plan.inputs.is_empty() {
            let c = config
                .binance
                .as_ref()
                .filter(|c| c.enabled)
                .ok_or_else(|| {
                    crate::Error::Invalid(
                        "factor inputs require enabled Binance configuration".into(),
                    )
                })?;
            app.start_factor_sources(factor_plan, c.clone())?;
        }
        if (requirements.needs_source(crate::requirements::BINANCE_SOURCE) || factor_bars)
            && let Some(c) = config.binance.filter(|c| c.enabled)
        {
            app.start_binance(c, &client)?;
        }
        if let Some(c) = config.predict_public.filter(|c| c.enabled) {
            app.start_predict(c, predict_tx).await?;
        }
        Ok(app)
    }
    pub async fn seed_binance_closed_kline(&self, symbol: &str, open_ms: i64) {
        self.last_kline.seed(symbol, open_ms).await;
    }
    pub async fn close(mut self) -> Result<()> {
        let mut error = self.failed().map(crate::Error::Invalid);
        self.stop.send_replace(true);
        for track in self.tracks.drain(..) {
            if let Err(e) = track.join().await {
                error.get_or_insert(e);
            }
        }
        for task in self.tasks.drain(..) {
            match task.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    error.get_or_insert(e);
                }
                Err(e) => {
                    error.get_or_insert(e.into());
                }
            }
        }
        self.feed.close();
        if let Some(capture) = self.capture.take() {
            match tokio::task::spawn_blocking(move || capture.close()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    error.get_or_insert(e);
                }
                Err(e) => {
                    error.get_or_insert(e.into());
                }
            }
        }
        if let Some(error) = error {
            return Err(error);
        }
        Ok(())
    }
}
impl Drop for MarketDataApplication {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}
