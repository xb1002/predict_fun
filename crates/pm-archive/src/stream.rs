use crate::{
    archive::{self, Seal},
    files::*,
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Segment {
    pub file: String,
    pub seal: Option<Seal>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub schema_version: u32,
    pub stream_id: String,
    pub segments: Vec<Segment>,
    pub closed: bool,
}
pub fn manifest_path(base: &Path) -> PathBuf {
    archive::sidecar(base, ".stream.json")
}
pub fn load(path: &Path) -> Result<Manifest> {
    let value: Manifest = serde_json::from_slice(&fs::read(path)?)?;
    ensure!(
        value.schema_version == 1 && !value.stream_id.is_empty() && !value.segments.is_empty(),
        "未知分片 schema/身份"
    );
    ensure!(
        value
            .segments
            .iter()
            .enumerate()
            .all(|(i, s)| s.seal.is_some() || (!value.closed && i + 1 == value.segments.len())),
        "分片封存顺序损坏"
    );
    let mut names = std::collections::BTreeSet::new();
    for s in &value.segments {
        archive::safe_child(path.parent().unwrap(), &s.file)?;
        ensure!(names.insert(&s.file), "重复分片");
        if let Some(seal) = &s.seal {
            ensure!(seal.source == s.file, "封存分片身份不一致");
        }
    }
    Ok(value)
}
pub struct SegmentedWriter {
    base: PathBuf,
    manifest_path: PathBuf,
    manifest: Manifest,
    file: Option<File>,
    encoder: Option<crate::compact::Encoder>,
    pending: Vec<u8>,
    failed: bool,
    bytes: u64,
    max_bytes: u64,
    max_age: Duration,
    started: Instant,
    _lock: DirectoryLock,
}
impl SegmentedWriter {
    pub fn resume(base: &Path, max_bytes: u64, max_age: Duration) -> Result<Self> {
        Self::resume_with_timeout(base, max_bytes, max_age, Duration::ZERO)
    }
    /// 后台写入可等待归档恢复释放锁；只等待锁竞争，其他存储错误直接返回。
    pub fn resume_with_timeout(
        base: &Path,
        max_bytes: u64,
        max_age: Duration,
        timeout: Duration,
    ) -> Result<Self> {
        let parent = base
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let base = parent.canonicalize()?.join(base.file_name().unwrap());
        let path = manifest_path(&base);
        if !path.exists() && !base.exists() && !archive::sidecar(&base, ".archive.json").exists() {
            return Self::create(&base, max_bytes, max_age);
        }
        let lock =
            DirectoryLock::acquire_with_timeout(archive::sidecar(&path, ".writer.lock"), timeout)?;
        let mut manifest = if path.exists() {
            load(&path)?
        } else {
            // 仅用于本模块拥有的旧评价 journal，原有已提交记录保持原始字节。
            let seal = if archive::sidecar(&base, ".archive.json").exists() {
                let existing: archive::Archive =
                    serde_json::from_slice(&fs::read(archive::sidecar(&base, ".archive.json"))?)?;
                archive::verify(base.parent().unwrap(), &existing)?;
                existing.seal
            } else {
                if crate::compact::is_compact(&base) {
                    crate::compact::recover(&base)?;
                } else {
                    repair_jsonl_tail(&base)?;
                }
                archive::seal(&base)?
            };
            archive::schedule_missing(&base, &seal)?;
            Manifest {
                schema_version: 1,
                stream_id: format!("{:x}", Sha256::digest(base.to_string_lossy().as_bytes())),
                segments: vec![Segment {
                    file: seal.source.clone(),
                    seal: Some(seal),
                }],
                closed: true,
            }
        };
        let file;
        let bytes;
        if manifest.segments.last().is_some_and(|s| s.seal.is_none()) {
            let path = base
                .parent()
                .unwrap()
                .join(&manifest.segments.last().unwrap().file);
            if crate::compact::is_compact(&path) {
                crate::compact::recover(&path)?;
                let seal = archive::seal(&path)?;
                archive::schedule_missing(&path, &seal)?;
                manifest.segments.last_mut().unwrap().seal = Some(seal);
                let name = part_name(&base, manifest.segments.len());
                let mut opened = new_file(&base.parent().unwrap().join(&name))?;
                opened.write_all(crate::compact::MAGIC)?;
                opened.sync_all()?;
                file = opened;
                bytes = 0;
                manifest.segments.push(Segment {
                    file: name,
                    seal: None,
                });
            } else {
                repair_jsonl_tail(&path)?;
                file = std::fs::OpenOptions::new().append(true).open(&path)?;
                bytes = file.metadata()?.len();
            }
        } else {
            let name = part_name(&base, manifest.segments.len());
            let mut opened = new_file(&base.parent().unwrap().join(&name))?;
            if crate::compact::is_compact(&base) {
                opened.write_all(crate::compact::MAGIC)?;
                opened.sync_all()?;
            }
            file = opened;
            bytes = 0;
            manifest.segments.push(Segment {
                file: name,
                seal: None,
            });
        }
        manifest.closed = false;
        atomic_write(&path, &serde_json::to_vec(&manifest)?, true)?;
        Ok(Self {
            encoder: crate::compact::is_compact(&base).then(crate::compact::Encoder::default),
            pending: Vec::new(),
            failed: false,
            base,
            manifest_path: path,
            manifest,
            file: Some(file),
            bytes,
            max_bytes,
            max_age,
            started: Instant::now(),
            _lock: lock,
        })
    }
    pub fn create(base: &Path, max_bytes: u64, max_age: Duration) -> Result<Self> {
        let parent = base
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let base = parent.canonicalize()?.join(base.file_name().unwrap());
        let manifest_path = manifest_path(&base);
        let lock = DirectoryLock::acquire(archive::sidecar(&manifest_path, ".writer.lock"))?;
        ensure!(!manifest_path.exists(), "分片清单已存在，不能覆盖");
        let mut file = new_file(&base)?;
        if crate::compact::is_compact(&base) {
            file.write_all(crate::compact::MAGIC)?;
            file.sync_all()?;
        }
        let manifest = Manifest {
            schema_version: 1,
            stream_id: format!("{:x}", Sha256::digest(base.to_string_lossy().as_bytes())),
            segments: vec![Segment {
                file: base
                    .file_name()
                    .unwrap()
                    .to_str()
                    .ok_or_else(|| anyhow::anyhow!("日志文件名必须为 UTF8"))?
                    .into(),
                seal: None,
            }],
            closed: false,
        };
        atomic_write(&manifest_path, &serde_json::to_vec(&manifest)?, false)?;
        Ok(Self {
            encoder: crate::compact::is_compact(&base).then(crate::compact::Encoder::default),
            pending: Vec::new(),
            failed: false,
            base,
            manifest_path,
            manifest,
            file: Some(file),
            bytes: 0,
            max_bytes,
            max_age,
            started: Instant::now(),
            _lock: lock,
        })
    }
    pub fn rotation_due(&self, buffered: usize) -> bool {
        self.bytes + buffered as u64 > 0
            && ((self.max_bytes > 0 && self.bytes + buffered as u64 >= self.max_bytes)
                || (!self.max_age.is_zero() && self.started.elapsed() >= self.max_age))
    }
    pub fn sync_all(&self) -> io::Result<()> {
        if self.failed || !self.pending.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "日志写入失败或有未完成记录",
            ));
        }
        self.file.as_ref().map_or(Ok(()), |f| f.sync_all())
    }
    fn save(&self) -> Result<()> {
        atomic_write(
            &self.manifest_path,
            &serde_json::to_vec(&self.manifest)?,
            true,
        )?;
        Ok(())
    }
    fn seal_current(&mut self) -> Result<()> {
        ensure!(
            !self.failed && self.pending.is_empty(),
            "日志写入失败或记录未完成，需恢复后封存"
        );
        if let Some(file) = self.file.take() {
            file.sync_all()?;
            drop(file);
            let segment = self.manifest.segments.last_mut().unwrap();
            let path = self.base.parent().unwrap().join(&segment.file);
            let seal = archive::seal(&path)?;
            segment.seal = Some(seal.clone());
            self.save()?;
            archive::schedule(&path, &seal)?;
        }
        Ok(())
    }
    pub fn rotate(&mut self) -> Result<()> {
        self.seal_current()?;
        let name = part_name(&self.base, self.manifest.segments.len());
        let mut file = new_file(&self.base.parent().unwrap().join(&name))?;
        if let Some(encoder) = &mut self.encoder {
            file.write_all(crate::compact::MAGIC)?;
            file.sync_all()?;
            *encoder = crate::compact::Encoder::default();
        }
        self.file = Some(file);
        self.manifest.segments.push(Segment {
            file: name,
            seal: None,
        });
        self.save()?;
        self.bytes = 0;
        self.started = Instant::now();
        Ok(())
    }
    pub fn finish(&mut self) -> Result<()> {
        self.seal_current()?;
        self.manifest.closed = true;
        self.save()
    }
}
impl Write for SegmentedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.failed {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "日志写入失败，必须恢复后重开",
            ));
        }
        if let Some(encoder) = &mut self.encoder {
            let result = (|| -> Result<()> {
                let file = self
                    .file
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("日志已封存"))?;
                for chunk in bytes.split_inclusive(|b| *b == b'\n') {
                    ensure!(
                        self.pending.len() + chunk.len() <= 8 * 1024 * 1024,
                        "采集记录超过8MiB"
                    );
                    self.pending.extend_from_slice(chunk);
                    if chunk.last() == Some(&b'\n') {
                        let frame = encoder.encode(&self.pending)?;
                        file.write_all(&frame)?;
                        self.bytes += self.pending.len() as u64;
                        self.pending.clear();
                    }
                }
                Ok(())
            })();
            if let Err(error) = result {
                self.failed = true;
                return Err(io::Error::other(error));
            }
            return Ok(bytes.len());
        }
        let n = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "日志已封存"))?
            .write(bytes)?;
        self.bytes += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.as_mut().map_or(Ok(()), |f| f.flush())
    }
}

fn part_name(base: &Path, index: usize) -> String {
    let name = base.file_name().unwrap().to_string_lossy();
    let extension = if crate::compact::is_compact(base) {
        "pmcap"
    } else {
        "jsonl"
    };
    format!(
        "{}.part-{index:06}.{extension}",
        name.trim_end_matches(&format!(".{extension}"))
    )
}

pub fn recover(path: &Path) -> Result<()> {
    let _guard = DirectoryLock::acquire(archive::sidecar(path, ".writer.lock"))?;
    recover_manifest(path, load(path)?)
}
pub(crate) fn recover_inactive_file(path: &Path) -> Result<()> {
    let _guard = DirectoryLock::acquire(archive::sidecar(path, ".writer.lock"))?;
    let manifest = load(path)?;
    if !manifest.closed {
        recover_manifest(path, manifest)?;
    }
    Ok(())
}
fn recover_manifest(path: &Path, mut manifest: Manifest) -> Result<()> {
    let root = path.parent().unwrap();
    for segment in &mut manifest.segments {
        let input = archive::safe_child(root, &segment.file)?;
        if segment.seal.is_none() {
            if crate::compact::is_compact(&input) {
                crate::compact::recover(&input)?;
            } else {
                repair_jsonl_tail(&input)?;
            }
            segment.seal = Some(archive::seal(&input)?);
        }
    }
    for segment in &manifest.segments {
        let input = root.join(&segment.file);
        archive::schedule_missing(&input, segment.seal.as_ref().unwrap())?;
    }
    // 登记失败（如 ENOSPC）时保持未关闭状态，下次恢复仍会重试。
    manifest.closed = true;
    atomic_write(path, &serde_json::to_vec(&manifest)?, true)?;
    Ok(())
}

pub fn recover_inactive(root: &Path) -> Result<usize> {
    let mut count = 0;
    for path in walk(root)?
        .into_iter()
        .filter(|p| p.to_string_lossy().ends_with(".stream.json"))
    {
        if load(&path)?.closed {
            continue;
        }
        match recover(&path) {
            Ok(()) => count += 1,
            Err(error)
                if error
                    .downcast_ref::<io::Error>()
                    .is_some_and(|e| e.kind() == io::ErrorKind::AlreadyExists) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(count)
}
