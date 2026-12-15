use super::*;

impl MarketDataApplication {
    pub(super) fn start_binance(
        &mut self,
        c: crate::config::BinanceConfig,
        client: &reqwest::Client,
    ) -> Result<()> {
        let app = self;
        let mut bbo_leases = HashMap::new();
        let mut bar_leases = HashMap::new();
        let prices = Arc::new(Mutex::new(super::prices::Prices::default()));
        for symbol in c
            .symbols
            .iter()
            .map(|symbol| symbol.to_ascii_lowercase())
            .collect::<BTreeSet<_>>()
        {
            bbo_leases.insert(
                symbol.clone(),
                app.ingestion.register(crate::ingestion::PartitionKey::new(
                    "binance", "bbo", &symbol, "", "",
                )),
            );
            bar_leases.insert(
                symbol.clone(),
                app.ingestion
                    .register(crate::ingestion::PartitionKey::kline(&symbol, "1s")),
            );
            let (worker, http, rest, feed, stop, failure) = (
                app.last_kline.clone(),
                client.clone(),
                c.rest_url.clone(),
                app.feed.clone(),
                app.stop.subscribe(),
                app.failure.clone(),
            );
            let ingestion = app.ingestion.clone();
            let lease = bar_leases[&symbol].clone();
            app.tasks.push(tokio::spawn(async move {
                let result = worker
                    .run(symbol.clone(), http, rest, feed, stop, ingestion, lease)
                    .await;
                if let Err(error) = &result {
                    failure
                        .lock()
                        .expect("market data failure lock")
                        .get_or_insert_with(|| format!("{symbol} 闭柱线程失败: {error}"));
                }
                result
            }));
        }
        let bbo_leases = Arc::new(bbo_leases);
        let bar_leases = Arc::new(bar_leases);
        let handles = super::subscriptions::spawn_group(
            &c.ws_urls,
            app.stop.subscribe(),
            |i, url| {
                let track = format!("track_{}", i + 1);
                let mut connection = ConnectionConfig::new(
                    format!("binance-{track}"),
                    binance::subscription_url(url, &c.symbols),
                );
                connection.idle_timeout = Duration::from_secs(30);
                let (feed, bars, ingestion, failure, bbo_leases, bar_leases, prices) = (
                    app.feed.clone(),
                    app.last_kline.clone(),
                    app.ingestion.clone(),
                    app.failure.clone(),
                    bbo_leases.clone(),
                    bar_leases.clone(),
                    prices.clone(),
                );
                Ok((
                    connection,
                    TrackSettings::default(),
                    Arc::new(move |raw| {
                        let (feed, bars, ingestion, track, failure, bbo_leases, bar_leases, prices) = (
                            feed.clone(),
                            bars.clone(),
                            ingestion.clone(),
                            track.clone(),
                            failure.clone(),
                            bbo_leases.clone(),
                            bar_leases.clone(),
                            prices.clone(),
                        );
                        async move {
                            if !reconnect::is_business(&raw.text) {
                                return Ok(());
                            }
                            for event in binance::parse(&raw.text, &track, raw.received_at_ns)? {
                                let key = event.envelope().key.clone();
                                if matches!(event.event, CanonicalEvent::Bar(_)) {
                                    let Some(lease) = bar_leases.get(&key) else {
                                        continue;
                                    };
                                    if let Err(error) =
                                        bars.accept(event, &ingestion, lease, &feed, &track)
                                    {
                                        failure.lock().unwrap().get_or_insert_with(|| {
                                            format!("{key} 闭柱输入失败: {error}")
                                        });
                                        return Err(error);
                                    }
                                } else {
                                    let Some(lease) = bbo_leases.get(&key) else {
                                        continue;
                                    };
                                    prices
                                        .lock()
                                        .unwrap()
                                        .binance(event, lease, &ingestion, &feed)?;
                                }
                            }
                            Ok(())
                        }
                        .boxed()
                    }),
                ))
            },
        )?;
        app.tracks.extend(handles);
        Ok(())
    }
}
