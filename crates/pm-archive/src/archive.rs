use crate::{files::*, tasks};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
};

pub fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Seal {
    pub schema_version: u32,
    pub source: String,
    pub bytes: u64,
    pub sha256: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Archive {
    pub seal: Seal,
    pub compressed: String,
    pub compressed_bytes: u64,
    pub compressed_sha256: String,
    #[serde(default)]
    pub format: Format,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    #[default]
    Zstd,
    JsonColumnsV1,
    JsonColumnsV2,
    CompactZstdV1,
    CaptureColumnsV1,
    SharedStateV1,
}
pub fn decoded(root: &Path, archive: &Archive) -> Result<Box<dyn Read>> {
    decoded_with_batch_size(root, archive, 64)
}

pub fn decoded_with_batch_size(
    root: &Path,
    archive: &Archive,
    columnar_batch_size: usize,
) -> Result<Box<dyn Read>> {
    let path = safe_child(root, &archive.compressed)?;
    Ok(match archive.format {
        Format::SharedStateV1 => Box::new(crate::shared_state::Reader::open(root, archive)?),
        Format::Zstd => Box::new(zstd::stream::read::Decoder::new(File::open(path)?)?),
        Format::CompactZstdV1 => Box::new(crate::compact::Reader::new(
            zstd::stream::read::Decoder::new(File::open(path)?)?,
            true,
        )?),
        Format::CaptureColumnsV1 => Box::new(crate::capture_columns::Reader::open(&path)?),
        Format::JsonColumnsV1 | Format::JsonColumnsV2 => Box::new(
            crate::columnar::Reader::open_with_batch_size(&path, columnar_batch_size)?,
        ),
    })
}
pub fn seal(path: &Path) -> Result<Seal> {
    seal_content(path, true)
}
/// 检查点是完整 JSON 文档，旧版本没有末尾换行，不能按残缺 JSONL 拒绝。
pub fn seal_json_document(path: &Path) -> Result<Seal> {
    serde_json::from_reader::<_, serde_json::Value>(std::io::BufReader::new(File::open(path)?))?;
    seal_content(path, false)
}
fn seal_content(path: &Path, require_newline: bool) -> Result<Seal> {
    let mut input = crate::compact::open(path, true)?;
    let mut digest = Sha256::new();
    let mut buffer = [0; 65536];
    let mut bytes = 0;
    let mut last = None;
    loop {
        let n = input.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
        bytes += n as u64;
        last = Some(buffer[n - 1]);
    }
    ensure!(
        !require_newline || last.is_none_or(|b| b == b'\n'),
        "封存 JSONL 存在不完整尾行"
    );
    let value = Seal {
        schema_version: 1,
        source: path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| anyhow::anyhow!("文件名必须为 UTF8"))?
            .into(),
        bytes,
        sha256: format!("{:x}", digest.finalize()),
    };
    let target = sidecar(path, ".seal.json");
    if target.exists() {
        ensure!(
            serde_json::from_slice::<Seal>(&fs::read(&target)?)? == value,
            "封存内容已改变"
        );
    } else {
        atomic_write(&target, &serde_json::to_vec(&value)?, false)?;
    }
    Ok(value)
}
pub fn schedule(path: &Path, seal: &Seal) -> Result<()> {
    tasks::persist(
        &path
            .parent()
            .ok_or_else(|| anyhow::anyhow!("缺少归档目录"))?
            .join(".archive/tasks"),
        &serde_json::to_vec(seal)?,
    )?;
    Ok(())
}
/// 只用于任务去重，不代替读回、交接或删除原文前的内容校验。
pub(crate) fn published(root: &Path, seal: &Seal) -> Result<Option<Archive>> {
    let input = safe_child(root, &seal.source)?;
    let bytes = match fs::read(sidecar(&input, ".archive.json")) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let archive: Archive = serde_json::from_slice(&bytes)?;
    ensure!(
        seal.schema_version == 1 && archive.seal == *seal,
        "已存在归档的封存身份不一致"
    );
    ensure!(
        fs::metadata(safe_child(root, &archive.compressed)?)?.len() == archive.compressed_bytes,
        "已发布压缩文件长度不一致"
    );
    Ok(Some(archive))
}
pub(crate) fn schedule_missing(path: &Path, seal: &Seal) -> Result<()> {
    if published(path.parent().unwrap(), seal)?.is_none() {
        schedule(path, seal)?;
    }
    Ok(())
}
pub fn safe_child(root: &Path, name: &str) -> Result<PathBuf> {
    ensure!(
        !name.is_empty()
            && Path::new(name).components().count() == 1
            && matches!(
                Path::new(name).components().next(),
                Some(std::path::Component::Normal(_))
            ),
        "归档文件名越界"
    );
    let path = root.join(name);
    validate_path(root, &path)?;
    Ok(path)
}
pub fn verify_reader(mut reader: impl Read, seal: &Seal) -> Result<()> {
    let mut digest = Sha256::new();
    let mut buffer = [0; 65536];
    let mut bytes = 0;
    loop {
        let n = reader.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
        bytes += n as u64;
    }
    ensure!(
        bytes == seal.bytes && format!("{:x}", digest.finalize()) == seal.sha256,
        "归档解压内容校验失败"
    );
    Ok(())
}
pub fn verify(root: &Path, archive: &Archive) -> Result<()> {
    ensure!(archive.seal.schema_version == 1, "未知归档 schema");
    let packed = safe_child(root, &archive.compressed)?;
    ensure!(
        fs::metadata(&packed)?.len() == archive.compressed_bytes
            && sha256_file(&packed)? == archive.compressed_sha256,
        "压缩文件校验失败"
    );
    verify_reader(decoded(root, archive)?, &archive.seal)
}
pub(crate) fn compress(root: &Path, seal: &Seal, mut format: Format, smallest: bool) -> Result<()> {
    ensure!(seal.schema_version == 1, "未知任务 schema");
    let input = safe_child(root, &seal.source)?;
    let manifest = sidecar(&input, ".archive.json");
    if manifest.exists() {
        let archive: Archive = serde_json::from_slice(&fs::read(manifest)?)?;
        ensure!(archive.seal == *seal, "已存在归档的封存身份不一致");
        verify(root, &archive)?;
        if input.exists() {
            verify_reader(crate::compact::open(&input, true)?, seal)?;
        }
        return Ok(());
    }
    verify_reader(crate::compact::open(&input, true)?, seal)?;
    if crate::compact::is_compact(&input) && format != Format::CaptureColumnsV1 {
        format = if smallest {
            Format::CaptureColumnsV1
        } else {
            Format::CompactZstdV1
        };
    }
    let compact_source = crate::compact::is_compact(&input);
    let smallest = smallest && format != Format::CompactZstdV1;
    let candidate = if smallest {
        let parquet = temporary_path(&sidecar(&input, ".parquet"));
        let zstd = temporary_path(&sidecar(&input, ".zst"));
        encode(&input, &parquet, format)?;
        let zstd_format = if compact_source {
            Format::CompactZstdV1
        } else {
            Format::Zstd
        };
        encode(&input, &zstd, zstd_format)?;
        // 只有胜出的候选会发布；在发布前完整验证它，无需解码丢弃的候选。
        let (selected, discarded) = if fs::metadata(&zstd)?.len() <= fs::metadata(&parquet)?.len() {
            format = zstd_format;
            (zstd, parquet)
        } else {
            (parquet, zstd)
        };
        fs::remove_file(discarded)?;
        Some(selected)
    } else {
        None
    };
    let output = sidecar(
        &input,
        if matches!(format, Format::Zstd | Format::CompactZstdV1) {
            ".zst"
        } else if format == Format::CaptureColumnsV1 {
            ".pmcol"
        } else {
            ".parquet"
        },
    );
    if output.exists() {
        verify_reader(decode_path(&output, format)?, seal)?;
        if let Some(candidate) = candidate {
            fs::remove_file(candidate)?;
        }
    } else {
        let temporary = if let Some(candidate) = candidate {
            candidate
        } else {
            let temporary = temporary_path(&output);
            encode(&input, &temporary, format)?;
            temporary
        };
        verify_reader(decode_path(&temporary, format)?, seal)?;
        publish_immutable(&temporary, &output)?;
    }
    let archive = Archive {
        seal: seal.clone(),
        compressed: output.file_name().unwrap().to_str().unwrap().into(),
        compressed_bytes: fs::metadata(&output)?.len(),
        compressed_sha256: sha256_file(&output)?,
        format,
    };
    atomic_write(&manifest, &serde_json::to_vec(&archive)?, false)?;
    Ok(())
}
fn encode(input: &Path, output: &Path, format: Format) -> Result<()> {
    ensure!(
        format != Format::SharedStateV1,
        "共享恢复历史须通过专用维护入口写入"
    );
    if format == Format::CaptureColumnsV1 {
        crate::capture_columns::write(input, output)?;
    } else if format == Format::CompactZstdV1 {
        let mut encoder = zstd::stream::write::Encoder::new(new_file(output)?, 6)?;
        crate::compact::pack(input, &mut encoder)?;
        encoder.finish()?.sync_all()?;
    } else if format == Format::Zstd {
        let runtime_log = input
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("runtime") && name.ends_with(".jsonl"));
        let mut encoder =
            zstd::stream::write::Encoder::new(new_file(output)?, if runtime_log { 6 } else { 3 })?;
        if runtime_log
            && !input
                .file_name()
                .unwrap()
                .to_string_lossy()
                .contains(".evaluation.")
        {
            // 累计指标快照可超过默认窗口；扩大匹配范围以复用相邻快照的相同内容。
            encoder.long_distance_matching(true)?;
            encoder.window_log(25)?;
        }
        io::copy(&mut File::open(input)?, &mut encoder)?;
        encoder.finish()?.sync_all()?;
    } else if format == Format::JsonColumnsV2 {
        crate::columnar::write_compact(input, output)?;
    } else {
        crate::columnar::write(input, output)?;
    }
    Ok(())
}
pub fn run_pending(root: &Path, max_tasks: usize) -> Result<usize> {
    run_pending_with_format(root, max_tasks, Format::Zstd)
}
fn decode_path(path: &Path, format: Format) -> Result<Box<dyn Read>> {
    Ok(match format {
        Format::SharedStateV1 => anyhow::bail!("共享恢复历史须携带封存身份解码"),
        Format::Zstd => Box::new(zstd::stream::read::Decoder::new(File::open(path)?)?),
        Format::CompactZstdV1 => Box::new(crate::compact::Reader::new(
            zstd::stream::read::Decoder::new(File::open(path)?)?,
            true,
        )?),
        Format::CaptureColumnsV1 => Box::new(crate::capture_columns::Reader::open(path)?),
        Format::JsonColumnsV1 | Format::JsonColumnsV2 => {
            Box::new(crate::columnar::Reader::open(path)?)
        }
    })
}
pub fn run_pending_with_format(root: &Path, max_tasks: usize, format: Format) -> Result<usize> {
    run_pending_impl(root, max_tasks, format, false)
}
/// 有界编码候选，发布更小的无损表示；已发布清单不重写。
pub fn run_pending_smallest(root: &Path, max_tasks: usize) -> Result<usize> {
    run_pending_impl(root, max_tasks, Format::JsonColumnsV1, true)
}
pub fn run_pending_compact(root: &Path, max_tasks: usize) -> Result<usize> {
    run_pending_impl(root, max_tasks, Format::JsonColumnsV2, true)
}
fn run_pending_impl(
    root: &Path,
    max_tasks: usize,
    format: Format,
    smallest: bool,
) -> Result<usize> {
    ensure!(max_tasks > 0, "任务批量必须大于零");
    fs::create_dir_all(root.join(".archive"))?;
    let _guard = match DirectoryLock::acquire(root.join(".archive/worker.lock")) {
        Ok(guard) => guard,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    let mut count = 0;
    for path in walk(&root.join(".archive/tasks"))? {
        if path.extension().is_none_or(|s| s != "json") {
            continue;
        }
        let seal: Seal = serde_json::from_slice(&fs::read(&path)?)?;
        compress(root, &seal, format, smallest)?;
        fs::remove_file(&path)?;
        sync_parent(&path)?;
        count += 1;
        if count == max_tasks {
            break;
        }
    }
    Ok(count)
}
