//! 常驻归档调度：历史只做低频目录发现，批次之间复用任务和清理队列。
use crate::{
    archive::{self, Archive, Format, Seal},
    files::{DirectoryLock, sync_parent},
    maintenance, stream,
};
use anyhow::{Result, ensure};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs, io,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

#[derive(Clone, Debug, Default, Serialize)]
pub struct Metrics {
    pub root: PathBuf,
    pub archived: u64,
    pub archived_raw_bytes: u64,
    pub duplicate_tasks_removed: u64,
    pub handed_off: u64,
    pub cleaned: u64,
    pub reclaimed_bytes: u64,
    pub pending_archives: u64,
    pub pending_raw_bytes: u64,
    pub pending_duplicates: u64,
    pub pending_cleanup: usize,
    pub waiting_for_consumer: usize,
    pub retained_by_age: usize,
    pub oldest_pending_seconds: f64,
    pub discovery_passes: u64,
    pub directory_entries: u64,
    pub discovery_seconds: f64,
    pub recovery_seconds: f64,
    pub compression_seconds: f64,
    pub duplicate_seconds: f64,
    pub verification_seconds: f64,
    pub cleanup_seconds: f64,
    pub elapsed_seconds: f64,
    pub archive_mib_per_second: f64,
}

#[derive(Clone)]
struct Task {
    path: PathBuf,
    seal: Seal,
    duplicate: bool,
    created: SystemTime,
}
#[derive(Clone)]
struct CleanupCandidate {
    archive: Archive,
    acknowledged: bool,
    due: Instant,
    published: SystemTime,
}
type Stamp = (SystemTime, u64);
fn stamp(path: &Path) -> io::Result<Stamp> {
    let metadata = fs::metadata(path)?;
    Ok((metadata.modified()?, metadata.len()))
}

pub struct Worker {
    root: PathBuf,
    format: Format,
    smallest: bool,
    cleanup_raw: bool,
    verified_handoff: bool,
    shared_state: bool,
    retain_raw: Duration,
    owners: BTreeSet<PathBuf>,
    streams: BTreeMap<PathBuf, Option<Stamp>>,
    registrations: BTreeSet<PathBuf>,
    tasks: VecDeque<Task>,
    duplicates: VecDeque<Task>,
    queued: BTreeSet<PathBuf>,
    ages: BTreeSet<(SystemTime, PathBuf)>,
    cleanup: BTreeMap<PathBuf, CleanupCandidate>,
    started: Instant,
    discovery_at: Option<Instant>,
    discovery_directories: VecDeque<PathBuf>,
    discovery_entries: Option<(PathBuf, fs::ReadDir)>,
    refresh_at: Option<Instant>,
    metrics: Metrics,
}
impl Worker {
    pub fn new(
        root: &Path,
        columnar: bool,
        cleanup_raw: bool,
        retain_raw: Duration,
    ) -> Result<Self> {
        fs::create_dir_all(root.join(".archive"))?;
        let root = root.canonicalize()?;
        let canonical = root.file_name().is_some_and(|name| name == "replay");
        let owners = BTreeSet::from([root.clone()]);
        Ok(Self {
            root,
            format: if !columnar {
                Format::Zstd
            } else if canonical {
                Format::JsonColumnsV2
            } else {
                Format::JsonColumnsV1
            },
            smallest: columnar,
            cleanup_raw,
            verified_handoff: canonical,
            shared_state: false,
            retain_raw,
            owners,
            streams: BTreeMap::new(),
            registrations: BTreeSet::new(),
            tasks: VecDeque::new(),
            duplicates: VecDeque::new(),
            queued: BTreeSet::new(),
            ages: BTreeSet::new(),
            cleanup: BTreeMap::new(),
            started: Instant::now(),
            discovery_at: None,
            discovery_directories: VecDeque::new(),
            discovery_entries: None,
            refresh_at: None,
            metrics: Metrics::default(),
        })
    }
    /// 显式允许支持归档续读的消费者接收已验证副本，不伪造业务处理进度。
    pub fn with_verified_handoff(mut self, enabled: bool) -> Self {
        self.verified_handoff |= enabled;
        self
    }
    /// 只由明确的 stateDir worker 开启；采集和普通审计流沿用原格式。
    pub fn with_shared_state(mut self, enabled: bool) -> Self {
        self.shared_state = enabled;
        self
    }
    fn track_cleanup(&mut self, path: PathBuf) -> Result<()> {
        if let std::collections::btree_map::Entry::Vacant(entry) = self.cleanup.entry(path) {
            let path = entry.key();
            let archive: Archive = serde_json::from_slice(&fs::read(path)?)?;
            let acknowledged = maintenance::acknowledged(path.parent().unwrap(), &archive.seal)?;
            let published = fs::metadata(path)?.modified()?;
            let delay = if acknowledged {
                self.retain_raw.saturating_sub(
                    SystemTime::now()
                        .duration_since(published)
                        .unwrap_or_default(),
                )
            } else {
                Duration::ZERO
            };
            entry.insert(CleanupCandidate {
                archive,
                acknowledged,
                due: Instant::now() + delay,
                published,
            });
        }
        Ok(())
    }
    pub fn metrics(&self) -> Metrics {
        let mut value = self.metrics.clone();
        value.root = self.root.clone();
        value.pending_cleanup = self.cleanup.len();
        for candidate in self.cleanup.values() {
            if !self.verified_handoff && !candidate.acknowledged {
                value.waiting_for_consumer += 1;
            }
            if SystemTime::now()
                .duration_since(candidate.published)
                .unwrap_or_default()
                < self.retain_raw
            {
                value.retained_by_age += 1;
            }
        }
        value.oldest_pending_seconds = self.ages.first().map_or(0.0, |(at, _)| {
            SystemTime::now()
                .duration_since(*at)
                .unwrap_or_default()
                .as_secs_f64()
        });
        value.elapsed_seconds = self.started.elapsed().as_secs_f64();
        value.archive_mib_per_second =
            value.archived_raw_bytes as f64 / 1048576.0 / value.elapsed_seconds.max(0.001);
        value
    }
    fn discover(&mut self) -> Result<()> {
        let started = Instant::now();
        if self.discovery_entries.is_none() && self.discovery_directories.is_empty() {
            self.discovery_directories.push_back(self.root.clone());
        }
        // 缓存树可能有数十万条目，每批限量续扫，给已就绪归档和其它根目录让路。
        for _ in 0..256 {
            if self.discovery_entries.is_none() {
                let Some(owner) = self.discovery_directories.pop_front() else {
                    break;
                };
                let entries = match fs::read_dir(&owner) {
                    Ok(entries) => entries,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                };
                self.discovery_entries = Some((owner, entries));
            }
            let (owner, entries) = self.discovery_entries.as_mut().unwrap();
            let Some(entry) = entries.next() else {
                self.discovery_entries = None;
                continue;
            };
            let entry = entry?;
            let owner = owner.clone();
            self.metrics.directory_entries += 1;
            let kind = entry.file_type()?;
            let name = entry.file_name();
            if kind.is_dir() {
                if name == ".archive" {
                    if self.owners.insert(owner) {
                        self.refresh_at = None;
                    }
                } else {
                    self.discovery_directories.push_back(entry.path());
                }
                continue;
            }
            if !kind.is_file() {
                continue;
            }
            let name = name.to_string_lossy();
            let path = entry.path();
            if name.ends_with(".stream.json") {
                self.streams.entry(path).or_insert(None);
                self.refresh_at = None;
            } else if let Some(raw) = name.strip_suffix(".archive.json")
                && self.cleanup_raw
                && owner.join(raw).try_exists()?
            {
                self.track_cleanup(path)?;
            } else if let Some(raw) = name.strip_suffix(".seal.json")
                && owner.join(raw).try_exists()?
                && !owner.join(format!("{raw}.archive.json")).try_exists()?
            {
                self.registrations.insert(path);
                self.refresh_at = None;
            } else {
                continue;
            }
            if self.owners.insert(owner) {
                self.refresh_at = None;
            }
        }
        if self.discovery_entries.is_none() && self.discovery_directories.is_empty() {
            self.metrics.discovery_passes += 1;
            self.discovery_at = Some(Instant::now());
        }
        self.metrics.discovery_seconds += started.elapsed().as_secs_f64();
        Ok(())
    }
    fn recover(&mut self) -> Result<()> {
        let started = Instant::now();
        for (path, known) in &mut self.streams {
            let current = match stamp(path) {
                Ok(current) => current,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            if *known == Some(current) {
                continue;
            }
            match stream::recover_inactive_file(path) {
                Ok(()) => *known = Some(stamp(path)?),
                Err(error) if busy(&error) => {}
                Err(error) => return Err(error),
            }
        }
        while let Some(path) = self.registrations.first().cloned() {
            let seal: Seal = serde_json::from_slice(&fs::read(&path)?)?;
            let raw = archive::safe_child(path.parent().unwrap(), &seal.source)?;
            archive::schedule_missing(&raw, &seal)?;
            self.registrations.remove(&path);
        }
        self.metrics.recovery_seconds += started.elapsed().as_secs_f64();
        Ok(())
    }
    fn refresh_tasks(&mut self) -> Result<()> {
        let started = Instant::now();
        for owner in &self.owners {
            let directory = owner.join(".archive/tasks");
            let entries = match fs::read_dir(&directory) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            for entry in entries {
                let entry = entry?;
                let path = entry.path();
                if path.extension().is_none_or(|ext| ext != "json") || self.queued.contains(&path) {
                    continue;
                }
                let seal: Seal = serde_json::from_slice(&fs::read(&path)?)?;
                let duplicate = archive::published(owner, &seal)?.is_some();
                let created = entry.metadata()?.modified()?;
                if duplicate {
                    self.metrics.pending_duplicates += 1;
                } else {
                    self.metrics.pending_archives += 1;
                    self.metrics.pending_raw_bytes += seal.bytes;
                    self.ages.insert((created, path.clone()));
                }
                self.queued.insert(path.clone());
                let task = Task {
                    path,
                    seal,
                    duplicate,
                    created,
                };
                if duplicate {
                    self.duplicates.push_back(task);
                } else {
                    self.tasks.push_back(task);
                }
            }
        }
        self.metrics.discovery_seconds += started.elapsed().as_secs_f64();
        self.refresh_at = Some(Instant::now());
        Ok(())
    }
    fn clean(&mut self, budget: usize) -> Result<bool> {
        if !self.cleanup_raw {
            return Ok(false);
        }
        let started = Instant::now();
        // 已有消费确认的片先释放空间；新交接可能需要额外写入收据。
        let mut ready = Vec::new();
        for (path, candidate) in &self.cleanup {
            if candidate.due > Instant::now() {
                continue;
            }
            ready.push((!candidate.acknowledged, candidate.due, path.clone()));
        }
        ready.sort();
        let more_ready = ready.len() > budget;
        let mut progress = false;
        for (_, _, path) in ready.into_iter().take(budget) {
            let mut candidate = self.cleanup[&path].clone();
            let owner = path.parent().unwrap();
            // monitor可在两个批次之间回收整个业务目录。
            if !owner.exists() {
                self.cleanup.remove(&path);
                continue;
            }
            fs::create_dir_all(owner.join(".archive"))?;
            let _lock = match DirectoryLock::acquire(owner.join(".archive/worker.lock")) {
                Ok(lock) => lock,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    self.cleanup.get_mut(&path).unwrap().due =
                        Instant::now() + Duration::from_secs(1);
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let raw = archive::safe_child(owner, &candidate.archive.seal.source)?;
            if !raw.exists() {
                self.cleanup.remove(&path);
                continue;
            }
            if self.shared_state
                && crate::shared_state::is_protected(owner, &candidate.archive.seal.source)?
            {
                // 旧格式归档也不能绕过最新检查点/活动 journal 的恢复保护。
                candidate.due = Instant::now() + Duration::from_secs(1);
                self.cleanup.insert(path, candidate);
                continue;
            }
            let archive: Archive = serde_json::from_slice(&fs::read(&path)?)?;
            ensure!(
                archive.seal == candidate.archive.seal,
                "清理候选封存身份已改变"
            );
            if !candidate.acknowledged {
                candidate.acknowledged = maintenance::acknowledged(owner, &archive.seal)?;
            }
            let needs_ack = !candidate.acknowledged;
            let age = SystemTime::now()
                .duration_since(fs::metadata(&path)?.modified()?)
                .unwrap_or_default();
            let mature = age >= self.retain_raw;
            if needs_ack && !self.verified_handoff {
                candidate.due = Instant::now() + Duration::from_secs(1);
                self.cleanup.insert(path, candidate);
                continue;
            }
            if needs_ack || mature {
                let verify_at = Instant::now();
                archive::verify(owner, &archive)?;
                if mature {
                    archive::verify_reader(crate::compact::open(&raw, true)?, &archive.seal)?;
                }
                self.metrics.verification_seconds += verify_at.elapsed().as_secs_f64();
            }
            if needs_ack {
                maintenance::acknowledge(owner, &archive.seal, "archive-reader-v1")?;
                candidate.acknowledged = true;
                self.metrics.handed_off += 1;
                progress = true;
            }
            if mature {
                let raw_bytes = fs::metadata(&raw)?.len();
                fs::remove_file(&raw)?;
                sync_parent(&raw)?;
                self.cleanup.remove(&path);
                self.metrics.cleaned += 1;
                self.metrics.reclaimed_bytes += raw_bytes;
                progress = true;
            } else {
                candidate.due = Instant::now() + self.retain_raw.saturating_sub(age);
                self.cleanup.insert(path, candidate);
            }
        }
        self.metrics.cleanup_seconds += started.elapsed().as_secs_f64();
        Ok(progress || more_ready)
    }
    /// 返回是否有进展；调用者有进展时应立即继续，空闲才轮询等待。
    pub fn tick(&mut self, budget: usize) -> Result<bool> {
        ensure!(budget > 0, "归档预算必须为正");
        let _maintenance = match DirectoryLock::acquire(self.root.join(".archive/maintenance.lock"))
        {
            Ok(lock) => lock,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        // 历史发现分批续扫，完整扫描结束30秒后重扫；仅跟踪归档 owner 的新任务。
        if self
            .discovery_at
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(30))
        {
            self.discover()?;
        }
        let mut progress = self.clean(budget)?;
        progress |= self.discovery_entries.is_some() || !self.discovery_directories.is_empty();
        if self
            .refresh_at
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(1))
        {
            self.recover()?;
            self.refresh_tasks()?;
        }
        let mut locks = BTreeMap::new();
        let mut removed = BTreeSet::new();
        let mut new_count = 0;
        let mut duplicate_count = 0;
        let duplicate_budget = budget.saturating_mul(256).min(4096);
        let mut new_remaining = self.tasks.len();
        let mut duplicate_remaining = self.duplicates.len();
        loop {
            let from_duplicates =
                self.tasks.is_empty() || new_remaining == 0 || new_count >= budget;
            if from_duplicates && (duplicate_remaining == 0 || duplicate_count >= duplicate_budget)
            {
                break;
            }
            let Some(task) = (if from_duplicates {
                &self.duplicates
            } else {
                &self.tasks
            })
            .front()
            .cloned() else {
                break;
            };
            if from_duplicates {
                duplicate_remaining -= 1;
            } else {
                new_remaining -= 1;
            }
            let owner = task
                .path
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .parent()
                .unwrap();
            if let std::collections::btree_map::Entry::Vacant(entry) = locks.entry(owner.to_owned())
            {
                let lock = match DirectoryLock::acquire(owner.join(".archive/worker.lock")) {
                    Ok(lock) => lock,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => break,
                    Err(error) => return Err(error.into()),
                };
                entry.insert(lock);
            }
            if self.shared_state && crate::shared_state::is_protected(owner, &task.seal.source)? {
                // Finish 在移除 guard 前就会持久发布任务；保留原任务等待解除保护。
                // 每轮每个队列项最多查看一次，轮转后继续其它任务，避免忙等或阻塞队首。
                let queue = if from_duplicates {
                    &mut self.duplicates
                } else {
                    &mut self.tasks
                };
                let deferred = queue.pop_front().unwrap();
                queue.push_back(deferred);
                continue;
            }
            let started = Instant::now();
            let duplicate = archive::published(owner, &task.seal)?.is_some();
            if !duplicate {
                if self.shared_state && crate::shared_state::eligible(owner, &task.seal.source)? {
                    crate::shared_state::archive_sealed(owner, &task.seal)?;
                } else {
                    archive::compress(owner, &task.seal, self.format, self.smallest)?;
                }
                self.metrics.archived += 1;
                self.metrics.archived_raw_bytes += task.seal.bytes;
                self.metrics.compression_seconds += started.elapsed().as_secs_f64();
            } else {
                self.metrics.duplicate_tasks_removed += 1;
                self.metrics.duplicate_seconds += started.elapsed().as_secs_f64();
            }
            if self.cleanup_raw {
                let raw = archive::safe_child(owner, &task.seal.source)?;
                if raw.exists() {
                    self.track_cleanup(archive::sidecar(&raw, ".archive.json"))?;
                }
            }
            match fs::remove_file(&task.path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound && duplicate => {}
                Err(error) => return Err(error.into()),
            }
            removed.insert(task.path.parent().unwrap().to_owned());
            if from_duplicates {
                duplicate_count += 1;
            } else {
                new_count += 1;
            }
            let task = if from_duplicates {
                self.duplicates.pop_front()
            } else {
                self.tasks.pop_front()
            }
            .unwrap();
            self.queued.remove(&task.path);
            if task.duplicate {
                self.metrics.pending_duplicates -= 1;
            } else {
                self.metrics.pending_archives -= 1;
                self.metrics.pending_raw_bytes -= task.seal.bytes;
                self.ages.remove(&(task.created, task.path));
            }
            progress = true;
        }
        // 归档发布已持久化；任务删除按目录批量同步，崩溃至多留下可重复清退的任务。
        for directory in removed {
            sync_parent(&directory.join("removed-task"))?;
        }
        drop(locks);
        progress |= self.clean(budget)?;
        Ok(progress)
    }
}
fn busy(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<io::Error>()
        .is_some_and(|error| error.kind() == io::ErrorKind::AlreadyExists)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn empty_cache_directories_are_not_task_owners_and_later_streams_are_found() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        for i in 0..32 {
            fs::create_dir_all(cache.join(i.to_string())).unwrap();
        }
        let mut worker = Worker::new(dir.path(), false, false, Duration::ZERO).unwrap();
        while worker.tick(1).unwrap() {}
        assert_eq!(worker.owners.len(), 1);
        let owner = cache.join("5");
        let raw = owner.join("late.jsonl");
        let mut writer = stream::SegmentedWriter::create(&raw, 0, Duration::ZERO).unwrap();
        writer.write_all(b"{}\n").unwrap();
        writer.finish().unwrap();
        worker.discovery_at = Some(Instant::now() - Duration::from_secs(31));
        while worker.tick(1).unwrap() {}
        assert_eq!(worker.owners.len(), 2);
        assert!(worker.owners.contains(&owner.canonicalize().unwrap()));
        assert_eq!(worker.metrics().archived, 1);
        assert_eq!(worker.metrics().discovery_passes, 2);
    }
}
