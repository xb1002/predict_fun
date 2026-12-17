use anyhow::{Result, ensure};
use std::{
    io,
    sync::{
        Arc, OnceLock,
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

enum Request {
    Dirty,
    Flush(mpsc::Sender<()>),
}

pub(super) struct JournalSync {
    tx: Option<SyncSender<Request>>,
    worker: Option<JoinHandle<()>>,
    failure: Arc<OnceLock<io::Error>>,
}

impl JournalSync {
    pub(super) fn start(
        interval: Duration,
        sync: impl FnMut() -> io::Result<()> + Send + 'static,
    ) -> Result<Self> {
        let (tx, rx) = mpsc::sync_channel(1);
        let failure = Arc::new(OnceLock::new());
        let error = failure.clone();
        let worker = thread::Builder::new()
            .name("predict-journal".into())
            .spawn(move || {
                run(rx, interval, sync, &error);
            })?;
        Ok(Self {
            tx: Some(tx),
            worker: Some(worker),
            failure,
        })
    }

    pub(super) fn check(&self) -> Result<()> {
        if let Some(error) = self.failure.get() {
            anyhow::bail!("Predict recovery sync failed: {error}");
        }
        ensure!(
            !self.worker.as_ref().unwrap().is_finished(),
            "Predict recovery worker stopped"
        );
        Ok(())
    }

    pub(super) fn notify(&self) -> bool {
        // 队列只存唤醒信号。同步期间的新追加会留下下一轮信号。
        self.failure.get().is_none()
            && matches!(
                self.tx.as_ref().unwrap().try_send(Request::Dirty),
                Ok(()) | Err(TrySendError::Full(_))
            )
    }

    pub(super) fn flush(&self) -> Result<()> {
        let (ack, done) = mpsc::channel();
        if self.tx.as_ref().unwrap().send(Request::Flush(ack)).is_err() || done.recv().is_err() {
            self.check()?;
            anyhow::bail!("Predict recovery flush interrupted");
        }
        Ok(())
    }
}

impl Drop for JournalSync {
    fn drop(&mut self) {
        drop(self.tx.take());
        let _ = self.worker.take().unwrap().join();
    }
}

fn run(
    rx: Receiver<Request>,
    interval: Duration,
    mut sync: impl FnMut() -> io::Result<()>,
    failure: &OnceLock<io::Error>,
) {
    while let Ok(request) = rx.recv() {
        if let Request::Flush(ack) = request {
            let _ = ack.send(());
            continue;
        }
        // 从首条脏记录计时，持续追加也不能推迟刷盘。
        let start = Instant::now();
        let mut flush = None;
        while let Some(left) = interval.checked_sub(start.elapsed()) {
            match rx.recv_timeout(left) {
                Ok(Request::Dirty) => continue,
                Ok(Request::Flush(ack)) => {
                    flush = Some(ack);
                    break;
                }
                Err(_) => break,
            }
        }
        if let Err(e) = sync() {
            let _ = failure.set(e);
            return;
        }
        if let Some(ack) = flush {
            let _ = ack.send(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn writes_during_sync_do_not_block_or_lose_the_next_batch() {
        let (entered, started) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let mut n = 0;
        let worker = JournalSync::start(Duration::from_millis(1), move || {
            n += 1;
            entered.send(n).unwrap();
            if n == 1 {
                wait.recv_timeout(Duration::from_secs(3)).unwrap();
            }
            Ok(())
        })
        .unwrap();
        assert!(worker.notify());
        assert_eq!(started.recv_timeout(Duration::from_secs(3)).unwrap(), 1);
        for _ in 0..100 {
            assert!(worker.notify());
        }
        release.send(()).unwrap();
        worker.flush().unwrap();
        assert_eq!(started.try_recv().unwrap(), 2);
        worker.flush().unwrap();
        assert!(started.try_recv().is_err());
    }

    #[test]
    fn drop_syncs_pending_batch() {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let worker = JournalSync::start(Duration::from_secs(60), move || {
            count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();
        assert!(worker.notify());
        drop(worker);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
}
