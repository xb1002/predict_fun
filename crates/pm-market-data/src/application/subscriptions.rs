use super::*;

pub(super) type SingleTrack = (ConnectionConfig, TrackSettings, reconnect::MessageHandler);

/// 来源只构建单轨协议；同一入口负责一/二/N 轨的建立。
pub(super) fn spawn_group(
    urls: &[String],
    stop: watch::Receiver<bool>,
    mut adapter: impl FnMut(usize, &str) -> Result<SingleTrack>,
) -> Result<Vec<TrackHandle>> {
    crate::ensure(
        !urls.is_empty() && urls.iter().all(|u| !u.trim().is_empty()),
        "empty subscription group",
    )?;
    urls.iter()
        .enumerate()
        .map(|(i, url)| {
            let (config, settings, handler) = adapter(i, url)?;
            reconnect::spawn(config, settings, stop.clone(), handler)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn group_builds_exactly_the_requested_number_of_single_tracks() {
        for count in 1..=3 {
            let (stop, rx) = watch::channel(false);
            let urls = vec!["ws://127.0.0.1:1".to_owned(); count];
            let handles = spawn_group(&urls, rx, |i, url| {
                Ok((
                    ConnectionConfig::new(format!("test-{i}"), url.into()),
                    TrackSettings::default(),
                    Arc::new(|_| async { Ok(()) }.boxed()),
                ))
            })
            .unwrap();
            assert_eq!(handles.len(), count);
            stop.send_replace(true);
            for handle in handles {
                handle.join().await.unwrap();
            }
        }
    }
}
