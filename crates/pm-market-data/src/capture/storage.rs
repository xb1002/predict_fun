use super::parquet::{self, Dataset};
use crate::{
    CaptureRecord, Error, Result,
    config::{CaptureConfig, FinalizationMode, ReplayFormat},
    ensure,
    sources::text,
    time,
};
use pm_archive::files::DirectoryLock;
pub(crate) use pm_archive::files::{atomic_write, new_file, sha256_file, temporary_path, walk};
pub use pm_archive::files::{publish_immutable, repair_jsonl_tail};
use pm_contracts::CanonicalEvent;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

static SEQUENCE: AtomicU64 = AtomicU64::new(0);
fn safe(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "._-".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect()
}
#[derive(Debug, Default)]
pub struct RecoverySummary {
    pub recovered_files: usize,
    pub repaired_bytes: u64,
    pub quarantined_files: usize,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
struct Job {
    dataset: Dataset,
    input: PathBuf,
    output: PathBuf,
    slug: String,
}
fn schedule(root: &Path, job: &Job) -> Result<()> {
    let bytes = serde_json::to_vec(job)?;
    pm_archive::tasks::persist(&root.join(".finalize/tasks"), &bytes)?;
    Ok(())
}

fn finalize(job: &Job) -> Result<()> {
    if !job.input.exists() && job.output.exists() {
        return Ok(());
    }
    if job.input.exists() {
        repair_jsonl_tail(&job.input)?;
    }
    fs::create_dir_all(job.output.parent().unwrap())?;
    let temporary = temporary_path(&job.output);
    if job.dataset == Dataset::Gzip {
        if !job.input.exists() {
            return Ok(());
        }
        let mut encoder = flate2::GzBuilder::new()
            .mtime(0)
            .write(new_file(&temporary)?, flate2::Compression::best());
        std::io::copy(&mut File::open(&job.input)?, &mut encoder)?;
        encoder.finish()?.sync_all()?;
    } else {
        parquet::write_sorted(&job.input, &temporary)?;
    }
    let mut target = job.output.clone();
    let mut index = 0;
    loop {
        match publish_immutable(&temporary, &target) {
            Ok(()) => break,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let same = if job.dataset == Dataset::Gzip {
                    sha256_file(&temporary)? == sha256_file(&target)?
                } else {
                    parquet::same_rows(&temporary, &target)?
                };
                if same {
                    fs::remove_file(&temporary)?;
                    break;
                }
                index += 1;
                let name = job.output.file_name().unwrap().to_string_lossy();
                let suffix = if job.dataset == Dataset::Gzip {
                    ".jsonl.gz"
                } else {
                    ".parquet"
                };
                target = job.output.with_file_name(format!(
                    "{}.part-{index}{suffix}",
                    name.trim_end_matches(suffix)
                ));
            }
            Err(error) => return Err(error.into()),
        }
    }
    if job.input.exists() {
        fs::remove_file(&job.input)?;
    }
    Ok(())
}
pub fn finalize_pending(root: &Path, max_tasks: Option<usize>) -> Result<usize> {
    let lock = root.join(".finalize/worker.lock");
    fs::create_dir_all(lock.parent().unwrap())?;
    let guard = match DirectoryLock::acquire(lock) {
        Ok(lock) => lock,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    let mut count = 0;
    for path in walk(&root.join(".finalize/tasks"))? {
        if path.extension().is_none_or(|v| v != "json") {
            continue;
        }
        let job: Job = serde_json::from_slice(&fs::read(&path)?)?;
        let resolved_root = root.canonicalize()?;
        for target in [&job.input, &job.output] {
            let parent = target
                .parent()
                .ok_or_else(|| Error::Invalid("job path has no parent".into()))?
                .canonicalize()?;
            ensure(
                parent.starts_with(&resolved_root),
                "finalization task escapes data root",
            )?;
            if target.exists() {
                ensure(
                    target.canonicalize()?.starts_with(&resolved_root),
                    "finalization file escapes data root",
                )?;
            }
        }
        finalize(&job)?;
        fs::remove_file(path)?;
        count += 1;
        if max_tasks.is_some_and(|max| count >= max) {
            break;
        }
    }
    drop(guard);
    Ok(count)
}
struct OpenSpool {
    file: File,
    job: Job,
    since_sync: usize,
    last_sync: i64,
    last_write: i64,
    close_at: i64,
}
pub struct MarketDataStore {
    root: PathBuf,
    config: CaptureConfig,
    segment: String,
    files: BTreeMap<PathBuf, OpenSpool>,
    finalizer_stop: Arc<AtomicBool>,
    finalizer: Option<JoinHandle<Result<()>>>,
    lock: Option<DirectoryLock>,
    closed: bool,
    replay: Option<pm_archive::stream::SegmentedWriter>,
    capture_sequence: u64,
    replay_markets: BTreeMap<String, super::lifecycle::Market>,
}
impl MarketDataStore {
    pub fn new(root: impl AsRef<Path>, config: CaptureConfig) -> Result<Self> {
        config.validate()?;
        fs::create_dir_all(root.as_ref())?;
        let root = root.as_ref().canonicalize()?;
        let lock = DirectoryLock::acquire(root.join(".capture.lock"))?;
        let segment = format!("{}-{}", std::process::id(), time::now_ns());
        let replay = if config.replay_journal_enabled {
            let extension = if config.replay_format == ReplayFormat::Compact {
                "pmcap"
            } else {
                "jsonl"
            };
            Some(pm_archive::stream::SegmentedWriter::create(
                &root.join(format!("replay/{segment}.{extension}")),
                8 * 1024 * 1024,
                Duration::from_secs(60),
            )?)
        } else {
            None
        };
        let stop = Arc::new(AtomicBool::new(false));
        let store = Self {
            root,
            config,
            segment,
            files: BTreeMap::new(),
            finalizer_stop: stop,
            finalizer: None,
            lock: Some(lock),
            closed: false,
            replay,
            capture_sequence: 0,
            replay_markets: BTreeMap::new(),
        };
        // 恢复完成后才启动定稿线程，避免扫描仍在修复的 partial。
        Ok(store)
    }
    fn start_finalizer(&mut self) -> Result<()> {
        if self.config.finalization_mode == FinalizationMode::Inline && self.finalizer.is_none() {
            let (root, stop) = (self.root.clone(), self.finalizer_stop.clone());
            self.finalizer = Some(thread::Builder::new().name("pm-finalizer".into()).spawn(
                move || {
                    while !stop.load(Ordering::SeqCst) {
                        if let Err(error) = finalize_pending(&root, Some(16)) {
                            tracing::error!(%error,"finalization failed; inputs retained");
                        }
                        thread::sleep(Duration::from_millis(200));
                    }
                    finalize_pending(&root, None)?;
                    Ok(())
                },
            )?);
        }
        Ok(())
    }
    pub fn append(&mut self, record: &CaptureRecord) -> Result<()> {
        ensure(!self.closed, "storage closed")?;
        self.start_finalizer()?;
        let (source, stream, key, _, _, received) = record.fields();
        self.capture_sequence += 1;
        let market_key = if self.replay.is_some() {
            super::lifecycle::observe(&mut self.replay_markets, record, self.capture_sequence)?
        } else {
            None
        };
        if let Some(writer) = &mut self.replay {
            // 同一个采集队列的顺序；不把它解释为回调完成顺序。
            let mut value = match record {
                CaptureRecord::Event(event) => {
                    let mut row = json!({"schema_version":1,"kind":"capture_event",
                        "capture_sequence":self.capture_sequence,"event":event.event});
                    if let Some(fields) = source_fields(record) {
                        row["source_fields"] = fields;
                    }
                    row
                }
                CaptureRecord::Metadata(metadata) => {
                    json!({"schema_version":1,"kind":"capture_metadata",
                    "capture_sequence":self.capture_sequence,"metadata":metadata})
                }
            };
            pm_archive::capture_ids::strip(&mut value);
            if let Some(key) = market_key {
                value["market_key"] = key.into();
            }
            // 一次交付完整行，避免序列化器逐字段触发细碎写入。
            let mut line = serde_json::to_vec(&value)?;
            line.push(b'\n');
            writer.write_all(&line)?;
            if self
                .capture_sequence
                .is_multiple_of(self.config.fsync_every_records as u64)
            {
                writer.sync_all()?;
            }
            if writer.rotation_due(0) {
                writer.rotate()?;
            }
            if matches!(record,CaptureRecord::Metadata(m) if m.stream=="market_definition") {
                writer.sync_all()?;
                atomic_write(
                    &self.root.join("replay-market-definitions.json"),
                    &serde_json::to_vec(&self.replay_markets)?,
                    true,
                )?;
            }
        }
        let (date, hour, minute) = time::partition(received);
        if !self.config.writes_compatibility() {
            return Ok(());
        }
        if source == "binance" && stream == "bbo" {
            let p = record.payload();
            let e = record.fields();
            let row = json!([
                e.4.div_euclid(1_000_000),
                e.5.div_euclid(1_000_000),
                text(&p["u"]),
                text(&p["b"]),
                text(&p["B"]),
                text(&p["a"]),
                text(&p["A"])
            ]);
            let input = self.root.join(format!(
                "binance/bbo/{}/{date}/{hour}-{}.jsonl.partial",
                safe(key),
                self.segment
            ));
            let output = input.with_file_name(format!("{hour}-{}.parquet", self.segment));
            let close_at =
                received.div_euclid(3_600_000_000_000) * 3_600_000_000_000 + 3_600_000_000_000;
            self.write(
                Job {
                    dataset: Dataset::Bbo,
                    input,
                    output,
                    slug: String::new(),
                },
                &row,
                close_at,
                received,
            )?;
        } else {
            let input = self.root.join(format!(
                "{}/{}/{}/{date}/{hour}-{minute}-{}.jsonl.partial",
                safe(source),
                safe(stream),
                safe(key),
                self.segment
            ));
            let output = input.with_file_name(format!("{hour}-{minute}-{}.jsonl.gz", self.segment));
            self.write(
                Job {
                    dataset: Dataset::Gzip,
                    input,
                    output,
                    slug: String::new(),
                },
                &compact(record),
                i64::MAX,
                received,
            )?;
        }
        Ok(())
    }
    pub(super) fn record_health(&mut self, metrics: &super::CaptureMetrics) -> Result<()> {
        let Some(writer) = &mut self.replay else {
            return Ok(());
        };
        let value = json!({"schema_version":1,"kind":"capture_status","timestamp_ns":time::now_ns(),
            "submitted":metrics.submitted.load(Ordering::Relaxed),
            "written":metrics.written.load(Ordering::Relaxed),
            "durable":metrics.durable.load(Ordering::Relaxed),
            "queue_depth":metrics.queue_depth.load(Ordering::Relaxed),
            "queue_high_water":metrics.queue_high_water.load(Ordering::Relaxed),
            "max_queue_wait_ns":metrics.max_queue_wait_ns.load(Ordering::Relaxed),
            "dropped":metrics.dropped.load(Ordering::Relaxed),
            "errors":metrics.errors.load(Ordering::Relaxed)});
        let mut line = serde_json::to_vec(&value)?;
        line.push(b'\n');
        writer.write_all(&line)?;
        writer.sync_all()?;
        let due = self
            .replay_markets
            .iter()
            .filter(|(_, market)| {
                !market.ready && time::now_ns() >= market.expiry_ns.saturating_add(45_000_000_000)
            })
            .map(|(slug, _)| slug.clone())
            .collect::<Vec<_>>();
        for slug in due {
            // 与前面的事件前缀在同一个采集线程提交，监控不必同时在线。
            let market = self.replay_markets.get_mut(&slug).unwrap();
            let ready = super::lifecycle::ready(
                market,
                self.capture_sequence,
                metrics.dropped.load(Ordering::Relaxed),
                metrics.errors.load(Ordering::Relaxed),
                time::now_ns(),
            );
            let mut line = serde_json::to_vec(&ready)?;
            line.push(b'\n');
            writer.write_all(&line)?;
            writer.sync_all()?;
            market.ready = true;
        }
        atomic_write(
            &self.root.join("capture-health.json"),
            &serde_json::to_vec(&value)?,
            true,
        )?;
        self.sync_replay()?;
        atomic_write(
            &self.root.join("replay-market-definitions.json"),
            &serde_json::to_vec(&self.replay_markets)?,
            true,
        )?;
        Ok(())
    }
    /// 批次提交只在采集线程执行；durable计数仅在此成功后推进。
    pub(super) fn sync_replay(&self) -> Result<()> {
        if let Some(writer) = &self.replay {
            writer.sync_all()?;
        }
        Ok(())
    }
    fn write(&mut self, job: Job, row: &Value, close_at: i64, received: i64) -> Result<()> {
        let path = job.input.clone();
        if !self.files.contains_key(&path) {
            fs::create_dir_all(path.parent().unwrap())?;
            let file = OpenOptions::new().append(true).create(true).open(&path)?;
            self.files.insert(
                path.clone(),
                OpenSpool {
                    file,
                    job,
                    since_sync: 0,
                    last_sync: time::now_ns(),
                    last_write: received,
                    close_at,
                },
            );
        }
        let opened = self.files.get_mut(&path).unwrap();
        serde_json::to_writer(&mut opened.file, row)?;
        opened.file.write_all(b"\n")?;
        opened.since_sync += 1;
        opened.last_write = received;
        if opened.since_sync >= self.config.fsync_every_records {
            opened.file.sync_all()?;
            opened.since_sync = 0;
            opened.last_sync = time::now_ns();
        }
        Ok(())
    }
    pub fn maintain(&mut self, now: i64) -> Result<()> {
        let mut close = Vec::new();
        for (path, opened) in &mut self.files {
            if opened.since_sync > 0
                && i128::from(now) - i128::from(opened.last_sync) >= 1_000_000_000
            {
                opened.file.sync_all()?;
                opened.since_sync = 0;
                opened.last_sync = now;
            }
            if now >= opened.close_at
                || (opened.job.dataset == Dataset::Gzip
                    && (i128::from(now) - i128::from(opened.last_write)) as f64
                        >= self.config.idle_close_seconds * 1e9)
            {
                close.push(path.clone());
            }
        }
        for path in close {
            self.seal(&path)?;
        }
        Ok(())
    }
    fn seal(&mut self, path: &Path) -> Result<()> {
        let mut opened = self.files.remove(path).unwrap();
        opened.file.sync_all()?;
        drop(opened.file);
        let name = path.file_name().unwrap().to_string_lossy();
        let sealed = path.with_file_name(format!(
            "{}.sealed-{}-{}.jsonl.partial",
            name.trim_end_matches(".jsonl.partial"),
            time::now_ns(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        // 定稿只读取封存副本，迟到事件可重新打开原路径而不会与压缩线程竞争。
        fs::rename(path, &sealed)?;
        opened.job.input = sealed;
        schedule(&self.root, &opened.job)
    }
    pub fn recover(&mut self, now: i64) -> Result<RecoverySummary> {
        ensure(self.files.is_empty(), "recovery requires unopened store")?;
        let definitions = self.root.join("replay-market-definitions.json");
        if definitions.is_file() {
            self.replay_markets = serde_json::from_slice(&fs::read(definitions)?)?;
            for market in self
                .replay_markets
                .values_mut()
                .filter(|market| !market.ready)
            {
                // 新连接不能证明停机期间没有丢失；保存定义，但保守保留中断证据。
                market.snapshot_seen = false;
                market.gap = true;
                market.last_sequence = 0;
            }
        }
        fs::create_dir_all(self.root.join(".finalize"))?;
        let recovery_lock = DirectoryLock::acquire(self.root.join(".finalize/worker.lock"))?;
        let mut result = RecoverySummary::default();
        // replay 的归档进程使用独立锁，采集恢复不能搬走它正在发布的临时文件。
        for path in pm_archive::files::walk_except(&self.root, &["replay", ".recovery"])? {
            let name = path.file_name().unwrap().to_string_lossy();
            if name.contains(".tmp-") {
                let quarantine = self.root.join(".recovery");
                fs::create_dir_all(&quarantine)?;
                fs::rename(
                    &path,
                    quarantine.join(format!(
                        "{}-{name}",
                        SEQUENCE.fetch_add(1, Ordering::Relaxed)
                    )),
                )?;
                result.quarantined_files += 1;
                continue;
            }
            if !name.ends_with(".jsonl.partial") {
                continue;
            }
            let bbo = path.starts_with(self.root.join("binance/bbo"));
            if !bbo {
                let mut first = String::new();
                BufReader::new(File::open(&path)?).read_line(&mut first)?;
                let recognized = serde_json::from_str::<Value>(&first).is_ok_and(|v| {
                    v["schema_version"] == 1
                        && v["source"].is_string()
                        && v["stream"].is_string()
                        && v["received_at_ms"].is_number()
                });
                if !recognized {
                    continue;
                }
            }
            result.repaired_bytes += repair_jsonl_tail(&path)?;
            result.recovered_files += 1;
            let original_name = name.trim_end_matches(".jsonl.partial");
            let filename = original_name.split(".sealed-").next().unwrap();
            let (dataset, slug, suffix) = if bbo {
                (Dataset::Bbo, String::new(), "parquet")
            } else {
                (Dataset::Gzip, String::new(), "jsonl.gz")
            };
            let output = path.with_file_name(format!("{filename}.{suffix}"));
            schedule(
                &self.root,
                &Job {
                    dataset,
                    input: path,
                    output,
                    slug,
                },
            )?;
        }
        self.maintain(now)?;
        drop(recovery_lock);
        self.start_finalizer()?;
        Ok(result)
    }
    pub fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.start_finalizer()?;
        let now = time::now_ns();
        self.maintain(now)?;
        for path in self.files.keys().cloned().collect::<Vec<_>>() {
            self.seal(&path)?;
        }
        self.finalizer_stop.store(true, Ordering::SeqCst);
        if let Some(task) = self.finalizer.take() {
            task.join()
                .map_err(|_| Error::Invalid("finalizer panicked".into()))??;
        }
        self.closed = true;
        if let Some(writer) = &mut self.replay {
            writer.finish()?;
        }
        self.lock.take();
        Ok(())
    }
}
impl Drop for MarketDataStore {
    fn drop(&mut self) {
        if let Err(error) = self.close() {
            tracing::error!(%error,"storage close failed");
        }
    }
}

/// 规范事件未覆盖、但旧兼容文件已经保存的字段。不能因关闭双份输出而丢失。
fn source_fields(record: &CaptureRecord) -> Option<Value> {
    let CaptureRecord::Event(event) = record else {
        return None;
    };
    let envelope = event.envelope();
    let payload = record.payload();
    if envelope.source == "predict_public" {
        return Some(payload.clone());
    }
    if envelope.source == "binance" && envelope.stream == "bbo" {
        return Some(json!({"bid_price":payload["b"],"ask_price":payload["a"],
            "bid_quantity":payload["B"],"ask_quantity":payload["A"]}));
    }
    // 低频Kline/Oracle以前的Gzip保存完整payload，包括收盘标志及数据源辅助字段。
    if matches!(
        event.event,
        CanonicalEvent::Bar(_) | CanonicalEvent::OraclePrice(_)
    ) {
        return Some(payload.clone());
    }
    None
}

fn compact(record: &CaptureRecord) -> Value {
    let (source, stream, key, _, event, received) = record.fields();
    let (source_time, track) = match record {
        CaptureRecord::Event(e) => (&e.envelope().server_time_source, &e.envelope().ingest_track),
        CaptureRecord::Metadata(e) => (&e.server_time_source, &e.ingest_track),
    };
    let iso = |ns| {
        chrono::DateTime::<chrono::Utc>::from_timestamp_nanos(ns)
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    };
    let mut value = json!({"schema_version":1,"source":source,"stream":stream,"key":key,"received_at":iso(received),"received_at_ms":received.div_euclid(1_000_000),"server_at":iso(event),"server_at_ms":event.div_euclid(1_000_000),"server_time_source":source_time,"payload":record.payload()});
    if let Some(track) = track {
        value["ingest_track"] = json!(track);
    }
    value["event_id"] = Value::Null;
    value["ts_event_ns"] = json!(event);
    value["ts_init_ns"] = json!(received);
    value
}

#[test]
fn recovery_leaves_concurrent_replay_archive_files_alone() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut store = MarketDataStore::new(
        root,
        CaptureConfig {
            replay_journal_enabled: true,
            ..Default::default()
        },
    )
    .unwrap();
    let temp = root.join("replay/test.pmcap.zst.tmp-123-1");
    fs::write(&temp, b"archive").unwrap();
    let nested = root.join("replay/.archive/tasks");
    fs::create_dir_all(&nested).unwrap();
    let task = nested.join("chunk.json.tmp-123-2");
    fs::write(&task, b"task").unwrap();
    fs::write(root.join("capture-health.json.tmp-456-1"), b"stale").unwrap();
    let partial = root.join("binance/bbo/btc/tick.jsonl.partial");
    fs::create_dir_all(partial.parent().unwrap()).unwrap();
    fs::write(&partial, b"[]\n[").unwrap();

    let result = store.recover(time::now_ns()).unwrap();
    assert_eq!(result.quarantined_files, 1);
    assert_eq!(result.recovered_files, 1);
    assert_eq!(fs::read(&partial).unwrap(), b"[]\n");
    assert_eq!(fs::read(&temp).unwrap(), b"archive");
    assert_eq!(fs::read(&task).unwrap(), b"task");
}
