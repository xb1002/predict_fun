use crate::{
    archive::{self, Archive, Seal},
    stream::{self, Segment},
};
use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, BufRead, BufReader, Read},
    path::{Path, PathBuf},
};

// 累计市场统计可能超过 8MiB，实时与历史读取采用相同的有界行大小。
const MAX_LINE_BYTES: usize = 32 * 1024 * 1024;

pub struct Input {
    pub identity: String,
    pub manifest: Option<PathBuf>,
    pub reader: Box<dyn Read>,
}
struct CheckedReader {
    reader: Box<dyn Read>,
    seal: Option<Seal>,
    digest: Sha256,
    bytes: u64,
}
fn active_len(path: &Path) -> Result<u64> {
    if crate::compact::is_compact(path) {
        crate::compact::logical_len(path)
    } else {
        Ok(fs::metadata(path)?.len())
    }
}
impl Read for CheckedReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let n = self.reader.read(buffer)?;
        self.digest.update(&buffer[..n]);
        self.bytes += n as u64;
        if let Some(seal) = &self.seal
            && (self.bytes > seal.bytes
                || (n == 0 && self.bytes != seal.bytes)
                || (self.bytes == seal.bytes
                    && format!("{:x}", self.digest.clone().finalize()) != seal.sha256))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "封存记录内容校验失败",
            ));
        }
        Ok(n)
    }
}
fn open_segment(root: &Path, segment: &Segment) -> Result<CheckedReader> {
    open_segment_with_batch_size(root, segment, 64)
}

fn open_segment_with_batch_size(
    root: &Path,
    segment: &Segment,
    columnar_batch_size: usize,
) -> Result<CheckedReader> {
    let path = archive::safe_child(root, &segment.file)?;
    let manifest = archive::sidecar(&path, ".archive.json");
    let reader: Box<dyn Read>;
    let seal;
    if manifest.exists() {
        let value: Archive = serde_json::from_slice(&fs::read(manifest)?)?;
        ensure!(
            value.seal.schema_version == 1 && value.seal.source == segment.file,
            "归档来源不一致"
        );
        if let Some(expected) = &segment.seal {
            ensure!(*expected == value.seal, "分片归档身份不一致");
        }
        reader = archive::decoded_with_batch_size(root, &value, columnar_batch_size)?;
        seal = Some(value.seal);
    } else {
        match File::open(&path) {
            Ok(file) => {
                reader = if crate::compact::is_compact(&path) {
                    Box::new(crate::compact::Reader::new(
                        BufReader::new(file),
                        segment.seal.is_some(),
                    )?)
                } else {
                    Box::new(file)
                };
                seal = segment.seal.clone();
            }
            Err(e)
                if e.kind() == io::ErrorKind::NotFound
                    && archive::sidecar(&path, ".archive.json").exists() =>
            {
                return open_segment_with_batch_size(root, segment, columnar_batch_size);
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(CheckedReader {
        reader,
        seal,
        digest: Sha256::new(),
        bytes: 0,
    })
}
struct StreamReader {
    root: PathBuf,
    segments: std::vec::IntoIter<Segment>,
    current: Option<CheckedReader>,
}
impl Read for StreamReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        loop {
            if let Some(reader) = &mut self.current {
                let n = reader.read(buffer)?;
                if n > 0 {
                    return Ok(n);
                }
                self.current = None;
            }
            match self.segments.next() {
                Some(segment) => {
                    self.current =
                        Some(open_segment(&self.root, &segment).map_err(io::Error::other)?)
                }
                None => return Ok(0),
            }
        }
    }
}
pub fn exists(base: &Path) -> bool {
    base.exists()
        || stream::manifest_path(base).exists()
        || archive::sidecar(base, ".archive.json").exists()
}

/// 原始字节逻辑长度；不解压历史，用于固定任务边界和积压观测。
pub fn logical_len(path: &Path) -> Result<u64> {
    let input = open(path)?;
    if let Some(path) = input.manifest {
        let root = path.parent().unwrap();
        let mut bytes = 0u64;
        for segment in stream::load(&path)?.segments {
            let len = match segment.seal {
                Some(seal) => seal.bytes,
                None => active_len(&archive::safe_child(root, &segment.file)?)?,
            };
            bytes = bytes
                .checked_add(len)
                .ok_or_else(|| anyhow::anyhow!("日志长度溢出"))?;
        }
        Ok(bytes)
    } else {
        let path = PathBuf::from(input.identity);
        let seal = archive::sidecar(&path, ".seal.json");
        if seal.exists() {
            Ok(serde_json::from_slice::<Seal>(&fs::read(seal)?)?.bytes)
        } else {
            active_len(&path)
        }
    }
}
pub fn open(path: &Path) -> Result<Input> {
    let text = path.to_string_lossy();
    let base = if let Some(s) = text
        .strip_suffix(".zst")
        .or_else(|| text.strip_suffix(".parquet"))
        .or_else(|| text.strip_suffix(".pmcol"))
        .or_else(|| text.strip_suffix(".pmshared"))
        .or_else(|| text.strip_suffix(".archive.json"))
    {
        PathBuf::from(s)
    } else {
        path.to_owned()
    };
    let manifest = if text.ends_with(".stream.json") {
        Some(path.to_owned())
    } else {
        let p = stream::manifest_path(&base);
        p.exists().then_some(p)
    };
    if let Some(path) = manifest {
        let path = path.canonicalize()?;
        let value = stream::load(&path)?;
        let root = path.parent().unwrap().to_owned();
        let first = value
            .segments
            .first()
            .ok_or_else(|| anyhow::anyhow!("空分片清单"))?;
        let identity = root.join(&first.file).to_string_lossy().into_owned();
        return Ok(Input {
            identity,
            manifest: Some(path),
            reader: Box::new(StreamReader {
                root,
                segments: value.segments.into_iter(),
                current: None,
            }),
        });
    }
    let root = base
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()?;
    let name = base
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow::anyhow!("输入文件名必须为 UTF8"))?
        .to_owned();
    let identity = root.join(&name).to_string_lossy().into_owned();
    let seal_path = archive::sidecar(&root.join(&name), ".seal.json");
    let seal = if seal_path.exists() {
        Some(serde_json::from_slice(&fs::read(seal_path)?)?)
    } else {
        None
    };
    let reader = open_segment(&root, &Segment { file: name, seal })?;
    Ok(Input {
        identity,
        manifest: None,
        reader: Box::new(reader),
    })
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct FileStamp {
    file: String,
    bytes: u64,
    modified_ns: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct ValidatedSegment {
    seal: Seal,
    stamp: FileStamp,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct PrefixCheckpoint {
    stream_id: String,
    segments: Vec<ValidatedSegment>,
}

/// 录制评价独立于关键审计写入；接受逻辑流路径及其清单路径。
pub fn evaluation_path(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    let base = text.strip_suffix(".stream.json").unwrap_or(&text);
    PathBuf::from(format!("{base}.evaluation.jsonl"))
}

pub fn evaluation_source(path: &Path) -> Result<Option<(PathBuf, u64)>> {
    let path = evaluation_path(path);
    if path.exists() || stream::manifest_path(&path).exists() {
        let bytes = logical_len(&path)?;
        Ok(Some((path, bytes)))
    } else {
        Ok(None)
    }
}

fn segment_stamp(root: &Path, segment: &Segment) -> Result<FileStamp> {
    let path = archive::safe_child(root, &segment.file)?;
    let receipt = archive::sidecar(&path, ".archive.json");
    let (file, meta) = if receipt.is_file() {
        let value: Archive = serde_json::from_slice(&fs::read(receipt)?)?;
        ensure!(
            Some(&value.seal) == segment.seal.as_ref(),
            "归档分片身份改变"
        );
        let meta = fs::metadata(archive::safe_child(root, &value.compressed)?)?;
        ensure!(meta.len() == value.compressed_bytes, "归档文件被截断");
        (value.compressed, meta)
    } else {
        let meta = fs::metadata(&path)?;
        ensure!(
            segment
                .seal
                .as_ref()
                .is_some_and(|s| crate::compact::is_compact(&path) || s.bytes == meta.len()),
            "封存文件长度改变"
        );
        (segment.file.clone(), meta)
    };
    Ok(FileStamp {
        file,
        bytes: meta.len(),
        modified_ns: meta
            .modified()?
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
            .to_string(),
    })
}

/// 封存片复用内容校验收据；当前片的前缀哈希由调用方校验。
pub struct IncrementalInput {
    pub identity: String,
    pub reader: Box<dyn Read>,
    pub prefix_start: u64,
    pub revalidated_bytes: u64,
    root: Option<PathBuf>,
    stream_id: String,
    segments: Vec<Segment>,
}
impl IncrementalInput {
    pub fn open(path: &Path, offset: u64, checkpoint: Option<&PrefixCheckpoint>) -> Result<Self> {
        let input = open(path)?;
        let Some(manifest_path) = input.manifest else {
            ensure!(checkpoint.is_none(), "已分片的来源不能替换为普通文件");
            return Ok(Self {
                identity: input.identity,
                reader: input.reader,
                prefix_start: 0,
                revalidated_bytes: 0,
                root: None,
                stream_id: String::new(),
                segments: vec![],
            });
        };
        let manifest = stream::load(&manifest_path)?;
        let root = manifest_path.parent().unwrap().to_owned();
        let mut prefix_start = 0;
        let mut revalidated_bytes = 0;
        let skip = checkpoint.map_or(0, |c| c.segments.len());
        if let Some(checkpoint) = checkpoint {
            ensure!(checkpoint.stream_id == manifest.stream_id, "日志流身份改变");
            ensure!(skip <= manifest.segments.len(), "已消费分片消失");
            for (expected, segment) in checkpoint.segments.iter().zip(&manifest.segments) {
                ensure!(
                    Some(&expected.seal) == segment.seal.as_ref(),
                    "已消费分片身份/顺序改变"
                );
                prefix_start += expected.seal.bytes;
                ensure!(prefix_start <= offset, "分片收据超过已消费游标");
                if segment_stamp(&root, segment)? != expected.stamp {
                    let mut reader = open_segment(&root, segment)?;
                    io::copy(&mut reader, &mut io::sink())?;
                    revalidated_bytes += expected.seal.bytes;
                }
            }
        }
        Ok(Self {
            identity: input.identity,
            reader: Box::new(StreamReader {
                root: root.clone(),
                segments: manifest
                    .segments
                    .iter()
                    .skip(skip)
                    .cloned()
                    .collect::<Vec<_>>()
                    .into_iter(),
                current: None,
            }),
            prefix_start,
            revalidated_bytes,
            root: Some(root),
            stream_id: manifest.stream_id,
            segments: manifest.segments,
        })
    }

    /// 游标只提交完整行；尾片最多重读一个分片，不扫描已封存历史。
    pub fn checkpoint(&self, offset: u64) -> Result<Option<(PrefixCheckpoint, String)>> {
        let Some(root) = &self.root else {
            return Ok(None);
        };
        let mut base = 0;
        let mut validated = vec![];
        let mut digest = Sha256::new();
        for segment in &self.segments {
            if let Some(seal) = &segment.seal
                && base + seal.bytes <= offset
            {
                validated.push(ValidatedSegment {
                    seal: seal.clone(),
                    stamp: segment_stamp(root, segment)?,
                });
                base += seal.bytes;
                continue;
            }
            let prefix = offset
                .checked_sub(base)
                .ok_or_else(|| anyhow::anyhow!("日志游标越界"))?;
            if prefix > 0 {
                let mut reader = open_segment(root, segment)?.take(prefix);
                let mut buffer = [0; 65536];
                let mut read = 0;
                loop {
                    let n = reader.read(&mut buffer)?;
                    if n == 0 {
                        break;
                    }
                    digest.update(&buffer[..n]);
                    read += n as u64;
                }
                ensure!(read == prefix, "当前片前缀被截断");
            }
            base = offset;
            break;
        }
        ensure!(base == offset, "日志游标超过分片清单");
        Ok(Some((
            PrefixCheckpoint {
                stream_id: self.stream_id.clone(),
                segments: validated,
            },
            format!("{:x}", digest.finalize()),
        )))
    }
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct TailCursor {
    pub offset: u64,
    pub identity: Option<String>,
    pub seals: std::collections::BTreeMap<String, Seal>,
}

struct SliceSegment {
    segment: Segment,
    start: u64,
    end: u64,
}

/// 只读取已提交的源区间；定位时直接跳过无关封存片，同片内复用解码器。
///
/// 局部读取不会验证整片 SHA；调用者必须核对选中记录的持久化摘要。
/// 逻辑偏移不随无损归档格式改变，不能当作压缩文件的物理 seek 偏移。
pub struct SliceReader {
    root: PathBuf,
    segments: Vec<SliceSegment>,
    current: Option<(usize, BufReader<CheckedReader>)>,
    position: u64,
    limit: u64,
    /// 实际打开并解码的分片数；跳过的封存片不计入。
    pub opened_segments: usize,
    /// 为定位而实际解码后丢弃的字节数，包含同片内的记录间隙。
    pub replayed_prefix_bytes: u64,
}

impl SliceReader {
    pub fn open(path: &Path, cursor: &TailCursor) -> Result<Self> {
        let source = open(path)?;
        let (root, identity, segments) = if let Some(manifest) = source.manifest {
            let value = stream::load(&manifest)?;
            (
                manifest.parent().unwrap().to_owned(),
                value.stream_id,
                value.segments,
            )
        } else {
            let base = PathBuf::from(&source.identity);
            let seal = archive::sidecar(&base, ".seal.json");
            let archived = archive::sidecar(&base, ".archive.json");
            let seal = if seal.is_file() {
                Some(serde_json::from_slice(&fs::read(seal)?)?)
            } else if archived.is_file() {
                Some(serde_json::from_slice::<Archive>(&fs::read(archived)?)?.seal)
            } else {
                None
            };
            (
                base.parent().unwrap().to_owned(),
                source.identity,
                vec![Segment {
                    file: base.file_name().unwrap().to_string_lossy().into_owned(),
                    seal,
                }],
            )
        };
        ensure!(
            cursor
                .identity
                .as_ref()
                .is_some_and(|expected| *expected == identity)
                || (cursor.offset == 0 && cursor.identity.is_none()),
            "区间读取源身份发生变化或缺失"
        );
        // 不读取分片正文，也能发现已经索引的封存片消失或被另一个身份替换。
        let current_seals: std::collections::BTreeMap<_, _> = segments
            .iter()
            .map(|segment| (segment.file.as_str(), segment.seal.as_ref()))
            .collect();
        for (file, seal) in &cursor.seals {
            ensure!(
                current_seals.get(file.as_str()) == Some(&Some(seal)),
                "区间读取已提交分片身份改变或消失"
            );
        }
        let mut located = vec![];
        let mut start = 0;
        for segment in segments {
            if start >= cursor.offset {
                break;
            }
            // 活动片的已提交长度由目录游标提供，不为定位扫描整个 pmcap。
            let end = if let Some(seal) = &segment.seal {
                start
                    .checked_add(seal.bytes)
                    .ok_or_else(|| anyhow::anyhow!("分片逻辑长度溢出"))?
            } else {
                cursor.offset
            };
            located.push(SliceSegment {
                segment,
                start,
                end,
            });
            start = end;
        }
        ensure!(start >= cursor.offset, "已提交游标超过分片清单");
        Ok(Self {
            root,
            segments: located,
            current: None,
            position: 0,
            limit: cursor.offset,
            opened_segments: 0,
            replayed_prefix_bytes: 0,
        })
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    fn reader_at(&mut self, offset: u64) -> Result<()> {
        let index = self
            .segments
            .partition_point(|segment| segment.end <= offset);
        let segment = &self.segments[index];
        if self.current.as_ref().is_some_and(|(i, _)| *i == index) {
            let bytes = offset - self.position;
            let consumed = io::copy(
                &mut self.current.as_mut().unwrap().1.by_ref().take(bytes),
                &mut io::sink(),
            )?;
            self.replayed_prefix_bytes += consumed;
            ensure!(consumed == bytes, "已提交源区间被截断");
        } else {
            let mut reader = BufReader::new(open_segment(&self.root, &segment.segment)?);
            self.opened_segments += 1;
            let prefix = offset - segment.start;
            let consumed = io::copy(&mut reader.by_ref().take(prefix), &mut io::sink())?;
            self.replayed_prefix_bytes += consumed;
            ensure!(consumed == prefix, "已提交源分片前缀被截断");
            self.current = Some((index, reader));
        }
        self.position = offset;
        Ok(())
    }

    /// 仅允许单调定位；不读取已提交游标之后的新增数据。
    pub fn forward_to(&mut self, offset: u64) -> Result<()> {
        ensure!(offset >= self.position, "区间读取不允许倒退");
        ensure!(offset <= self.limit, "区间读取超过已提交游标");
        if offset == self.position {
            return Ok(());
        }
        if offset == self.limit {
            self.current = None;
            self.position = offset;
            return Ok(());
        }
        self.reader_at(offset)
    }

    /// 清空并复用 buffer，返回一条完整行的字节数；已提交末尾返回 0。
    pub fn read_line(&mut self, buffer: &mut Vec<u8>) -> Result<usize> {
        buffer.clear();
        if self.position == self.limit {
            return Ok(0);
        }
        self.reader_at(self.position)?;
        let (index, reader) = self.current.as_mut().unwrap();
        let available = self.segments[*index].end.min(self.limit) - self.position;
        let bytes = reader
            .take(available.min((MAX_LINE_BYTES + 1) as u64))
            .read_until(b'\n', buffer)?;
        ensure!(buffer.len() <= MAX_LINE_BYTES, "区间记录超过 32MiB");
        ensure!(
            bytes > 0 && buffer.last() == Some(&b'\n'),
            "已提交源记录被截断或定位不在完整行边界"
        );
        self.position += bytes as u64;
        Ok(bytes)
    }
}

/// 仅用于只追加的健康日志。已消费封存片依赖清单身份，当前片保留 reader，
/// 恢复时最多重读当前片前缀，不从逻辑流起点重新解压全部历史。
pub struct Tail {
    pub cursor: TailCursor,
    pub replayed_prefix_bytes: u64,
    current: Option<(String, BufReader<CheckedReader>)>,
    pending: Vec<u8>,
}
impl Tail {
    pub fn new(cursor: TailCursor) -> Self {
        Self {
            cursor,
            replayed_prefix_bytes: 0,
            current: None,
            pending: vec![],
        }
    }
    pub fn poll(
        &mut self,
        path: &Path,
        max_bytes: usize,
        mut on_line: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        self.replayed_prefix_bytes = 0;
        let source = open(path)?;
        let (root, identity, segments) = if let Some(manifest) = source.manifest {
            let value = stream::load(&manifest)?;
            (
                manifest.parent().unwrap().to_owned(),
                value.stream_id,
                value.segments,
            )
        } else {
            let base = PathBuf::from(&source.identity);
            let root = base.parent().unwrap().to_owned();
            let seal = archive::sidecar(&base, ".seal.json");
            let archived = archive::sidecar(&base, ".archive.json");
            let seal = if seal.is_file() {
                Some(serde_json::from_slice(&fs::read(seal)?)?)
            } else if archived.is_file() {
                Some(serde_json::from_slice::<Archive>(&fs::read(archived)?)?.seal)
            } else {
                None
            };
            (
                root,
                source.identity,
                vec![Segment {
                    file: base.file_name().unwrap().to_string_lossy().into_owned(),
                    seal,
                }],
            )
        };
        if let Some(expected) = &self.cursor.identity {
            ensure!(*expected == identity, "健康源身份发生变化");
        }
        self.cursor.identity = Some(identity);
        let mut base = 0;
        let mut processed = 0;
        let mut rows = 0;
        for segment in segments {
            let len = match &segment.seal {
                Some(seal) => seal.bytes,
                None => active_len(&archive::safe_child(&root, &segment.file)?)?,
            };
            if let Some(expected) = self.cursor.seals.get(&segment.file) {
                ensure!(
                    Some(expected) == segment.seal.as_ref(),
                    "已消费分片身份改变"
                );
            }
            // 无新增时不为活动分片重放已提交前缀；尾部半行仍必须留给 reader。
            if self.cursor.offset == base + len && self.pending.is_empty() {
                if let Some(seal) = &segment.seal {
                    self.cursor.seals.insert(segment.file.clone(), seal.clone());
                }
                base += len;
                continue;
            }
            if let Some(seal) = &segment.seal {
                self.cursor.seals.insert(segment.file.clone(), seal.clone());
                // 未完成的尾行属于当前 reader，不能阻止跳过之前已消费的封存片。
                let pending_here = !self.pending.is_empty()
                    && self
                        .current
                        .as_ref()
                        .is_some_and(|(name, _)| *name == segment.file);
                if self.cursor.offset >= base + len && !pending_here {
                    base += len;
                    continue;
                }
            }
            ensure!(
                self.cursor.offset >= base && self.cursor.offset <= base + len,
                "健康源被截断"
            );
            if self
                .current
                .as_ref()
                .is_none_or(|(name, _)| *name != segment.file)
            {
                // 通知只需逐行筛选，避免列式归档一次展开64条大统计记录。
                let mut reader = open_segment_with_batch_size(&root, &segment, 1)?;
                let prefix = self.cursor.offset - base;
                let consumed = io::copy(&mut (&mut reader).take(prefix), &mut io::sink())?;
                self.replayed_prefix_bytes += consumed;
                ensure!(consumed == prefix, "健康源前缀被截断");
                self.current = Some((segment.file.clone(), BufReader::new(reader)));
            }
            let reader = &mut self.current.as_mut().unwrap().1;
            if segment.seal.is_some() {
                reader.get_mut().seal = segment.seal.clone();
            }
            loop {
                // 限制单行，避免损坏的日志无界占用内存。
                let mut bounded =
                    (&mut *reader).take((MAX_LINE_BYTES + 1 - self.pending.len()) as u64);
                let n = bounded.read_until(b'\n', &mut self.pending)?;
                ensure!(self.pending.len() <= MAX_LINE_BYTES, "健康记录超过 32MiB");
                if self.pending.last() == Some(&b'\n') {
                    on_line(&self.pending)?;
                    self.cursor.offset += self.pending.len() as u64;
                    processed += self.pending.len();
                    rows += 1;
                    self.pending.clear();
                    if processed >= max_bytes {
                        return Ok(rows);
                    }
                } else if n == 0 {
                    ensure!(
                        segment.seal.is_none() || self.pending.is_empty(),
                        "封存健康日志有不完整尾行"
                    );
                    break;
                }
            }
            if segment.seal.is_none() {
                return Ok(rows);
            }
            self.current = None;
            base += len;
        }
        ensure!(self.cursor.offset <= base, "健康源被截断");
        Ok(rows)
    }
}
