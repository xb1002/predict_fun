use crate::{
    archive::{self, Archive, Seal},
    files::*,
    input, stream,
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

#[derive(Serialize, Deserialize)]
struct Receipt {
    schema_version: u32,
    reader_version: u32,
    consumer: String,
    seal: Seal,
}
#[derive(Serialize, Deserialize)]
struct ReceiptBucket {
    schema_version: u32,
    receipts: BTreeMap<String, Receipt>,
}
fn validate_receipt(receipt: &Receipt) -> Result<()> {
    ensure!(
        receipt.schema_version == 1
            && receipt.reader_version == 1
            && receipt.seal.schema_version == 1
            && !receipt.consumer.is_empty(),
        "未知或无效消费确认"
    );
    Ok(())
}
fn bucket_path(root: &Path, seal: &Seal) -> PathBuf {
    let identity = receipt_dir(root, seal);
    let key = identity.file_name().unwrap().to_string_lossy();
    root.join(".archive/ack-index")
        .join(format!("{}.json", &key[..2]))
}
fn load_bucket(path: &Path) -> Result<ReceiptBucket> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(ReceiptBucket {
                schema_version: 1,
                receipts: BTreeMap::new(),
            });
        }
        Err(error) => return Err(error.into()),
    };
    let bucket: ReceiptBucket = serde_json::from_slice(&bytes)?;
    ensure!(bucket.schema_version == 1, "未知收据索引版本");
    for (key, receipt) in &bucket.receipts {
        validate_receipt(receipt)?;
        ensure!(
            *key == format!("{:x}", Sha256::digest(serde_json::to_vec(receipt)?)),
            "收据索引内容哈希不匹配"
        );
    }
    Ok(bucket)
}
fn persist_receipt(root: &Path, receipt: Receipt) -> Result<()> {
    validate_receipt(&receipt)?;
    let path = bucket_path(root, &receipt.seal);
    fs::create_dir_all(path.parent().unwrap())?;
    let _lock = DirectoryLock::acquire_with_timeout(
        archive::sidecar(&path, ".lock"),
        Duration::from_secs(30),
    )?;
    let mut bucket = load_bucket(&path)?;
    let bytes = serde_json::to_vec(&receipt)?;
    let key = format!("{:x}", Sha256::digest(&bytes));
    if let Some(existing) = bucket.receipts.get(&key) {
        ensure!(serde_json::to_vec(existing)? == bytes, "收据哈希内容冲突");
        return Ok(());
    }
    bucket.receipts.insert(key, receipt);
    atomic_write(&path, &serde_json::to_vec(&bucket)?, true)?;
    Ok(())
}
fn receipt_dir(root: &Path, seal: &Seal) -> PathBuf {
    root.join(".archive/acks").join(format!(
        "{:x}",
        Sha256::digest(format!("{}:{}", seal.source, seal.sha256).as_bytes())
    ))
}
pub(crate) fn acknowledge(root: &Path, seal: &Seal, consumer: &str) -> Result<()> {
    let receipt = Receipt {
        schema_version: 1,
        reader_version: 1,
        consumer: consumer.into(),
        seal: seal.clone(),
    };
    persist_receipt(root, receipt)
}
pub fn acknowledge_input(path: &Path, offset: u64, consumer: &str) -> Result<()> {
    ensure!(!consumer.is_empty(), "消费确认缺少身份");
    let input = input::open(path)?;
    if let Some(manifest) = input.manifest {
        let value = stream::load(&manifest)?;
        let mut end = 0u64;
        for segment in value.segments {
            let Some(seal) = segment.seal else {
                break;
            };
            end = end
                .checked_add(seal.bytes)
                .ok_or_else(|| anyhow::anyhow!("分片总长度溢出"))?;
            if end > offset {
                break;
            }
            acknowledge(manifest.parent().unwrap(), &seal, consumer)?;
        }
    } else {
        let raw = PathBuf::from(&input.identity);
        let seal_path = archive::sidecar(&raw, ".seal.json");
        if seal_path.exists() {
            let seal: Seal = serde_json::from_slice(&fs::read(seal_path)?)?;
            if seal.bytes <= offset {
                acknowledge(raw.parent().unwrap(), &seal, consumer)?;
            }
        }
    }
    Ok(())
}
pub(crate) fn acknowledged(root: &Path, seal: &Seal) -> Result<bool> {
    if load_bucket(&bucket_path(root, seal))?
        .receipts
        .values()
        .any(|receipt| receipt.seal == *seal)
    {
        return Ok(true);
    }
    for path in walk(&receipt_dir(root, seal))? {
        if path.extension().is_none_or(|s| s != "json") {
            continue;
        }
        let receipt: Receipt = serde_json::from_slice(&fs::read(path)?)?;
        validate_receipt(&receipt)?;
        if receipt.seal == *seal && !receipt.consumer.is_empty() {
            return Ok(true);
        }
    }
    Ok(false)
}

#[derive(Default, Debug, Serialize)]
pub struct MetadataReport {
    pub migrated_receipts: usize,
    pub removed_directories: usize,
    pub removed_duplicate_tasks: usize,
    pub quarantined_missing_tasks: usize,
    pub missing_referenced_tasks: usize,
}
#[derive(Serialize, Deserialize)]
struct OrphanTaskBucket {
    schema_version: u32,
    tasks: BTreeMap<String, String>,
}
fn quarantine_task(owner: &Path, path: &Path, seal: Seal) -> Result<()> {
    ensure!(seal.schema_version == 1, "未知隔离任务版本");
    let bytes = fs::read(path)?;
    let key = format!("{:x}", Sha256::digest(&bytes));
    ensure!(
        path.file_name().unwrap().to_string_lossy() == format!("{key}.json"),
        "缺失任务内容哈希不匹配"
    );
    let target = owner
        .join(".archive/orphan-tasks")
        .join(format!("{}.json", &key[..2]));
    let mut bucket: OrphanTaskBucket = match fs::read(&target) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => OrphanTaskBucket {
            schema_version: 1,
            tasks: BTreeMap::new(),
        },
        Err(error) => return Err(error.into()),
    };
    ensure!(bucket.schema_version == 1, "未知隔离任务索引版本");
    for (key, original) in &bucket.tasks {
        ensure!(
            *key == format!("{:x}", Sha256::digest(original.as_bytes())),
            "隔离任务索引内容哈希不匹配"
        );
    }
    let original = String::from_utf8(bytes)?;
    if let Some(existing) = bucket.tasks.get(&key) {
        ensure!(*existing == original, "隔离任务哈希内容冲突");
    } else {
        bucket.tasks.insert(key, original);
        atomic_write(&target, &serde_json::to_vec(&bucket)?, true)?;
    }
    fs::remove_file(path)?;
    sync_parent(path)?;
    Ok(())
}
/// 只迁移内容寻址且身份正确的旧收据；发布并同步索引后才删除对应旧文件。
pub fn compact_metadata(root: &Path, budget: usize) -> Result<MetadataReport> {
    compact_metadata_with_orphans(root, budget, false)
}
pub fn compact_metadata_with_orphans(
    root: &Path,
    budget: usize,
    quarantine_missing: bool,
) -> Result<MetadataReport> {
    ensure!(budget > 0, "元数据维护预算必须为正");
    fs::create_dir_all(root.join(".archive"))?;
    let _maintenance = DirectoryLock::acquire(root.join(".archive/maintenance.lock"))?;
    let mut report = MetadataReport::default();
    for owner in directories(root)? {
        fs::create_dir_all(owner.join(".archive"))?;
        let _worker = DirectoryLock::acquire(owner.join(".archive/worker.lock"))?;
        let mut stream_locks = Vec::new();
        let mut referenced = BTreeSet::new();
        if quarantine_missing {
            // 只有离线流可以隔离；持写入锁后快照引用，防止与新分片发布竞争。
            for entry in fs::read_dir(&owner)? {
                let path = entry?.path();
                if !path.to_string_lossy().ends_with(".stream.json") {
                    continue;
                }
                stream_locks.push(DirectoryLock::acquire(archive::sidecar(
                    &path,
                    ".writer.lock",
                ))?);
                referenced.extend(
                    stream::load(&path)?
                        .segments
                        .into_iter()
                        .map(|segment| segment.file),
                );
            }
        }
        for path in walk(&owner.join(".archive/acks"))? {
            if report.migrated_receipts >= budget {
                break;
            }
            if path.extension().is_none_or(|e| e != "json") {
                continue;
            }
            let bytes = fs::read(&path)?;
            let receipt: Receipt = serde_json::from_slice(&bytes)?;
            validate_receipt(&receipt)?;
            let expected_parent = receipt_dir(&owner, &receipt.seal);
            ensure!(
                path.parent() == Some(expected_parent.as_path()),
                "旧收据目录与封存身份不匹配"
            );
            ensure!(
                path.file_name().unwrap().to_string_lossy()
                    == format!("{:x}.json", Sha256::digest(&bytes)),
                "旧收据内容哈希不匹配"
            );
            persist_receipt(&owner, receipt)?;
            fs::remove_file(&path)?;
            sync_parent(&path)?;
            match fs::remove_dir(&expected_parent) {
                Ok(()) => {
                    sync_parent(&expected_parent)?;
                    report.removed_directories += 1;
                }
                Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => {}
                Err(error) => return Err(error.into()),
            }
            report.migrated_receipts += 1;
        }
        for path in walk(&owner.join(".archive/tasks"))? {
            if report.removed_duplicate_tasks + report.quarantined_missing_tasks >= budget {
                break;
            }
            if path.extension().is_none_or(|e| e != "json") {
                continue;
            }
            let seal: Seal = serde_json::from_slice(&fs::read(&path)?)?;
            if archive::published(&owner, &seal)?.is_some() {
                // 不依赖文件名相似性：完整核验已发布副本后才回收重复任务。
                let raw = archive::safe_child(&owner, &seal.source)?;
                let value: Archive =
                    serde_json::from_slice(&fs::read(archive::sidecar(&raw, ".archive.json"))?)?;
                archive::verify(&owner, &value)?;
                fs::remove_file(&path)?;
                sync_parent(&path)?;
                report.removed_duplicate_tasks += 1;
            } else if quarantine_missing {
                let raw = archive::safe_child(&owner, &seal.source)?;
                if !raw.exists() {
                    if referenced.contains(&seal.source) {
                        report.missing_referenced_tasks += 1;
                    } else {
                        quarantine_task(&owner, &path, seal)?;
                        report.quarantined_missing_tasks += 1;
                    }
                }
            }
        }
    }
    Ok(report)
}
pub fn directories(root: &Path) -> Result<BTreeSet<PathBuf>> {
    fs::create_dir_all(root)?;
    let root = root.canonicalize()?;
    let mut roots = BTreeSet::from([root.clone()]);
    for path in walk(&root)? {
        let name = path.to_string_lossy();
        if name.ends_with(".stream.json")
            || name.ends_with(".seal.json")
            || name.ends_with(".archive.json")
        {
            roots.insert(path.parent().unwrap().to_owned());
        }
    }
    Ok(roots)
}
pub fn run_tree(root: &Path, max_tasks: usize) -> Result<usize> {
    run_tree_with_format(root, max_tasks, archive::Format::Zstd)
}
/// 规范原始流的存储交接：保留可续读的稳定stream身份，不要求先跑一次回测。
/// 只在已发布压缩片校验成功后确认，收据复用，避免每轮重读历史内容。
pub fn handoff_archives(root: &Path, max_tasks: usize, consumer: &str) -> Result<usize> {
    ensure!(!consumer.is_empty(), "存储交接缺少读者身份");
    let mut count = 0;
    for owner in directories(root)? {
        for entry in fs::read_dir(&owner)? {
            if count >= max_tasks {
                return Ok(count);
            }
            let path = entry?.path();
            if !path.to_string_lossy().ends_with(".archive.json") {
                continue;
            }
            let value: Archive = serde_json::from_slice(&fs::read(&path)?)?;
            if acknowledged(&owner, &value.seal)? {
                continue;
            }
            archive::verify(&owner, &value)?;
            acknowledge(&owner, &value.seal, consumer)?;
            count += 1;
        }
    }
    Ok(count)
}
pub fn run_tree_with_format(
    root: &Path,
    max_tasks: usize,
    format: archive::Format,
) -> Result<usize> {
    let mut count = 0;
    for directory in directories(root)? {
        if count >= max_tasks {
            break;
        }
        count += archive::run_pending_with_format(&directory, max_tasks - count, format)?;
    }
    Ok(count)
}
pub fn run_tree_smallest(root: &Path, max_tasks: usize) -> Result<usize> {
    let mut count = 0;
    for directory in directories(root)? {
        if count >= max_tasks {
            break;
        }
        count += archive::run_pending_smallest(&directory, max_tasks - count)?;
    }
    Ok(count)
}
/// 适合全量规范行情；v2 与 Zstd 比较后只发布较小的一份。
pub fn run_tree_compact(root: &Path, max_tasks: usize) -> Result<usize> {
    let mut count = 0;
    for directory in directories(root)? {
        if count >= max_tasks {
            break;
        }
        count += archive::run_pending_compact(&directory, max_tasks - count)?;
    }
    Ok(count)
}
#[derive(Default, Debug, Serialize)]
pub struct SpaceReport {
    pub total_bytes: u64,
    pub active_bytes: u64,
    pub sealed_raw_bytes: u64,
    pub compressed_bytes: u64,
    pub metadata_bytes: u64,
    pub temporary_bytes: u64,
    pub other_bytes: u64,
    pub pending_tasks: u64,
    pub archives: u64,
    pub acknowledged_raw_candidate_bytes: u64,
}
pub fn inspect(root: &Path) -> Result<SpaceReport> {
    let mut report = SpaceReport::default();
    for path in walk(root)? {
        let size = fs::metadata(&path)?.len();
        let name = path.to_string_lossy();
        report.total_bytes += size;
        if name.contains(".tmp-") {
            report.temporary_bytes += size;
        } else if name.ends_with(".jsonl")
            || name.ends_with(".jsonl.partial")
            || crate::compact::is_compact(&path)
        {
            if archive::sidecar(&path, ".seal.json").exists()
                || path
                    .file_name()
                    .is_some_and(|n| n.to_string_lossy().contains(".sealed-"))
            {
                report.sealed_raw_bytes += size;
            } else {
                report.active_bytes += size;
            }
        } else if name.ends_with(".zst")
            || name.ends_with(".pmshared")
            || path.ends_with(".archive/state-shared/blocks.pack")
            || name.ends_with(".pmcol")
            || name.ends_with(".parquet")
            || name.ends_with(".gz")
            || name.ends_with(".zip")
        {
            report.compressed_bytes += size;
        } else if name.ends_with(".seal.json")
            || name.ends_with(".stream.json")
            || name.ends_with(".archive.json")
            || name.ends_with(".lock")
            || path.components().any(|c| c.as_os_str() == ".archive")
        {
            report.metadata_bytes += size;
        } else {
            report.other_bytes += size;
        }
        if name.ends_with(".archive.json") {
            report.archives += 1;
            let value: Archive = serde_json::from_slice(&fs::read(&path)?)?;
            let owner = path.parent().unwrap();
            let raw = archive::safe_child(owner, &value.seal.source)?;
            if raw.exists() && acknowledged(owner, &value.seal)? {
                report.acknowledged_raw_candidate_bytes += fs::metadata(raw)?.len();
            }
        }
        if path.parent().is_some_and(|p| {
            p.file_name().is_some_and(|n| n == "tasks")
                && p.parent()
                    .is_some_and(|p| p.file_name().is_some_and(|n| n == ".archive"))
        }) && path.extension().is_some_and(|e| e == "json")
        {
            report.pending_tasks += 1;
        }
    }
    Ok(report)
}
#[derive(Default, Debug, Serialize)]
pub struct CleanupReport {
    pub removed_files: usize,
    pub reclaimed_bytes: u64,
    pub waiting_for_consumer: usize,
    pub retained_by_age: usize,
}
pub fn cleanup(root: &Path, retain_raw: Duration) -> Result<CleanupReport> {
    let mut report = CleanupReport::default();
    for owner in directories(root)? {
        fs::create_dir_all(owner.join(".archive"))?;
        let _guard = match DirectoryLock::acquire(owner.join(".archive/worker.lock")) {
            Ok(lock) => lock,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        };
        for entry in fs::read_dir(&owner)? {
            let path = entry?.path();
            if !path.to_string_lossy().ends_with(".archive.json") {
                continue;
            }
            let value: Archive = serde_json::from_slice(&fs::read(&path)?)?;
            let raw = archive::safe_child(&owner, &value.seal.source)?;
            if !raw.exists() {
                continue;
            }
            if !acknowledged(&owner, &value.seal)? {
                report.waiting_for_consumer += 1;
                continue;
            }
            let age = SystemTime::now()
                .duration_since(fs::metadata(&path)?.modified()?)
                .unwrap_or(Duration::ZERO);
            if age < retain_raw {
                report.retained_by_age += 1;
                continue;
            }
            archive::verify(&owner, &value)?;
            archive::verify_reader(crate::compact::open(&raw, true)?, &value.seal)?;
            let raw_bytes = fs::metadata(&raw)?.len();
            fs::remove_file(&raw)?;
            sync_parent(&raw)?;
            report.removed_files += 1;
            report.reclaimed_bytes += raw_bytes;
        }
    }
    Ok(report)
}
