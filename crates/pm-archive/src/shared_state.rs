//! 已封存恢复历史的无损内容共享；热恢复入口和活动 journal 不参与迁移。
//!
//! pack 只追加、已发布区间不可修改。recipe 直接寻址独立 Zstd 块，既不引用
//! 其他 recipe，也不需要重放历史 delta。索引只用于写入去重，不参与读取。
use crate::{
    archive::{self, Archive, Format, Seal},
    files::{
        DirectoryLock, atomic_write, new_file, publish_immutable, sha256_file, sync_parent,
        temporary_path,
    },
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{self, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

const MIN_BLOCK: usize = 4096;
const MAX_BLOCK: usize = 65536;
const CUT_MASK: u64 = (1 << 14) - 1;
const INDEX_ENTRY: u64 = 48;
const STORE: &str = ".archive/state-shared";
const GEAR: [u64; 256] = {
    let mut table = [0; 256];
    let mut index = 0;
    while index < 256 {
        table[index] = gear(index as u8);
        index += 1;
    }
    table
};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Block {
    sha256: String,
    offset: u64,
    compressed_bytes: u32,
    bytes: u32,
}
#[derive(Serialize, Deserialize)]
struct Recipe {
    schema_version: u32,
    seal: Seal,
    blocks: Vec<Block>,
}
#[derive(Serialize, Deserialize)]
struct Retired {
    schema_version: u32,
    seal: Seal,
    archive: Option<Archive>,
}

#[derive(Default, Debug, Serialize)]
pub struct Report {
    pub dry_run: bool,
    pub candidates: usize,
    pub protected_files: usize,
    pub processed: usize,
    pub logical_bytes: u64,
    pub new_blocks: u64,
    pub reused_blocks: u64,
    pub new_compressed_bytes: u64,
    pub recipe_bytes: u64,
    pub removed_files: usize,
    pub reclaimed_bytes: u64,
    pub last_source: Option<String>,
}

fn checkpoint_name(name: &str) -> bool {
    name.strip_prefix("checkpoint-")
        .and_then(|s| s.strip_suffix(".json"))
        .is_some_and(|s| !s.is_empty() && !s.contains('.'))
}
fn state_name(name: &str) -> bool {
    checkpoint_name(name)
        || name
            .strip_prefix("recovery-")
            .and_then(|s| s.strip_suffix(".jsonl"))
            .is_some_and(|s| !s.is_empty() && !s.contains('.'))
}

/// 不获取 runtime 锁、不修改启动门禁。只有已封存且不是最新两份 checkpoint
/// 或 guard 指向 journal 的文件可处理；新增 checkpoint 只会让已有候选更旧。
fn protected(root: &Path) -> Result<BTreeSet<String>> {
    let mut checkpoints = BTreeSet::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let name = name.strip_suffix(".archive.json").unwrap_or(&name);
        if checkpoint_name(name) {
            checkpoints.insert(name.to_owned());
        }
    }
    let mut result = checkpoints
        .into_iter()
        .rev()
        .take(2)
        .collect::<BTreeSet<_>>();
    match fs::read_to_string(root.join(".recovery-active")) {
        Ok(name) => {
            // 异常 guard 不允许猜测，整次维护失败且保持原数据。
            ensure!(
                name.starts_with("recovery-") && name.ends_with(".jsonl"),
                "恢复活动标记无效"
            );
            archive::safe_child(root, &name)?;
            result.insert(name);
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(result)
}

pub(crate) fn is_protected(root: &Path, source: &str) -> Result<bool> {
    Ok(state_name(source) && protected(root)?.contains(source))
}

pub(crate) fn eligible(root: &Path, source: &str) -> Result<bool> {
    Ok(state_name(source)
        && !is_protected(root, source)?
        && archive::sidecar(&archive::safe_child(root, source)?, ".seal.json").is_file())
}

fn store(root: &Path) -> Result<PathBuf> {
    let path = root.join(STORE);
    crate::files::validate_path(root, &path.join("blocks.pack"))?;
    Ok(path)
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn hash_bytes(hash: &str) -> Result<[u8; 32]> {
    ensure!(
        hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
        "共享块摘要无效"
    );
    let mut result = [0; 32];
    for (index, slot) in result.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&hash[index * 2..index * 2 + 2], 16)?;
    }
    Ok(result)
}
fn lookup(directory: &Path, hash: &[u8; 32]) -> Result<Option<Block>> {
    let path = directory.join(format!("{:02x}.idx", hash[0]));
    let mut input = match File::open(&path) {
        Ok(input) => input,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let bytes = input.metadata()?.len();
    ensure!(bytes % INDEX_ENTRY == 0, "共享索引被截断");
    let mut left = 0;
    let mut right = bytes / INDEX_ENTRY;
    let mut entry = [0; INDEX_ENTRY as usize];
    while left < right {
        let mid = left + (right - left) / 2;
        input.seek(SeekFrom::Start(mid * INDEX_ENTRY))?;
        input.read_exact(&mut entry)?;
        match entry[..32].cmp(hash) {
            std::cmp::Ordering::Less => left = mid + 1,
            std::cmp::Ordering::Greater => right = mid,
            std::cmp::Ordering::Equal => {
                return Ok(Some(Block {
                    sha256: digest_hex(hash),
                    offset: u64::from_le_bytes(entry[32..40].try_into()?),
                    compressed_bytes: u32::from_le_bytes(entry[40..44].try_into()?),
                    bytes: u32::from_le_bytes(entry[44..48].try_into()?),
                }));
            }
        }
    }
    Ok(None)
}
fn digest_hex(hash: &[u8]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}
fn publish_index(directory: &Path, additions: &BTreeMap<String, Block>) -> Result<()> {
    let buckets = additions
        .values()
        .map(|b| b.sha256[..2].to_owned())
        .collect::<BTreeSet<_>>();
    for bucket in buckets {
        let path = directory.join(format!("{bucket}.idx"));
        let added = additions
            .values()
            .filter(|b| b.sha256.starts_with(&bucket))
            .collect::<Vec<_>>();
        let mut old: Box<dyn Read> = match File::open(&path) {
            Ok(file) => {
                ensure!(file.metadata()?.len() % INDEX_ENTRY == 0, "共享索引被截断");
                Box::new(BufReader::new(file))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Box::new(io::empty()),
            Err(error) => return Err(error.into()),
        };
        let temporary = temporary_path(&path);
        let mut output = new_file(&temporary)?;
        let mut item = [0u8; INDEX_ENTRY as usize];
        let mut next = added.into_iter().peekable();
        loop {
            let n = old.read(&mut item[..1])?;
            if n == 0 {
                break;
            }
            old.read_exact(&mut item[1..])?;
            while next
                .peek()
                .is_some_and(|b| hash_bytes(&b.sha256).unwrap().as_slice() < &item[..32])
            {
                write_index_entry(&mut output, next.next().unwrap())?;
            }
            if next
                .peek()
                .is_some_and(|b| hash_bytes(&b.sha256).unwrap().as_slice() == &item[..32])
            {
                next.next();
            }
            output.write_all(&item)?;
        }
        for block in next {
            write_index_entry(&mut output, block)?;
        }
        output.sync_all()?;
        drop(output);
        fs::rename(&temporary, &path)?;
        sync_parent(&path)?;
    }
    Ok(())
}
fn write_index_entry(output: &mut File, block: &Block) -> Result<()> {
    output.write_all(&hash_bytes(&block.sha256)?)?;
    output.write_all(&block.offset.to_le_bytes())?;
    output.write_all(&block.compressed_bytes.to_le_bytes())?;
    output.write_all(&block.bytes.to_le_bytes())?;
    Ok(())
}

const fn gear(byte: u8) -> u64 {
    // 固定 gear 表的无依赖生成式；左移会在 64 字节内消除旧前缀影响。
    let mut value = (byte as u64).wrapping_add(0x9e3779b97f4a7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}

pub struct Reader {
    pack: File,
    blocks: std::vec::IntoIter<Block>,
    current: io::Cursor<Vec<u8>>,
}
impl Reader {
    pub fn open(root: &Path, archive: &Archive) -> Result<Self> {
        let path = archive::safe_child(root, &archive.compressed)?;
        let recipe: Recipe = serde_json::from_reader(BufReader::new(File::open(path)?))?;
        ensure!(
            recipe.schema_version == 1 && recipe.seal == archive.seal,
            "共享归档身份不匹配"
        );
        let total = recipe
            .blocks
            .iter()
            .try_fold(0u64, |total, block| -> Result<u64> {
                validate_block(block)?;
                total
                    .checked_add(u64::from(block.bytes))
                    .ok_or_else(|| anyhow::anyhow!("共享归档长度溢出"))
            })?;
        ensure!(total == archive.seal.bytes, "共享归档索引长度不匹配");
        Ok(Self {
            pack: File::open(store(root)?.join("blocks.pack"))?,
            blocks: recipe.blocks.into_iter(),
            current: io::Cursor::new(Vec::new()),
        })
    }
}
fn validate_block(block: &Block) -> Result<()> {
    hash_bytes(&block.sha256)?;
    ensure!(
        block.bytes > 0
            && block.bytes as usize <= MAX_BLOCK
            && block.compressed_bytes > 0
            && block.compressed_bytes as usize <= MAX_BLOCK + 1024,
        "共享块长度越界"
    );
    block
        .offset
        .checked_add(u64::from(block.compressed_bytes))
        .ok_or_else(|| anyhow::anyhow!("共享块偏移溢出"))?;
    Ok(())
}
impl Read for Reader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        loop {
            let n = self.current.read(buffer)?;
            if n > 0 {
                return Ok(n);
            }
            let Some(block) = self.blocks.next() else {
                return Ok(0);
            };
            self.pack.seek(SeekFrom::Start(block.offset))?;
            let mut compressed = vec![0; block.compressed_bytes as usize];
            self.pack.read_exact(&mut compressed)?;
            let bytes = zstd::bulk::decompress(&compressed, block.bytes as usize)?;
            if bytes.len() != block.bytes as usize || digest(&bytes) != block.sha256 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "共享块内容校验失败",
                ));
            }
            self.current = io::Cursor::new(bytes);
        }
    }
}

fn append_block(
    directory: &Path,
    pack: &mut File,
    bytes: &[u8],
    blocks: &mut Vec<Block>,
    additions: &mut BTreeMap<String, Block>,
    report: &mut Report,
) -> Result<()> {
    let hash = digest(bytes);
    let existing = match additions.get(&hash) {
        Some(block) => Some(block.clone()),
        None => lookup(directory, &hash_bytes(&hash)?)?,
    };
    let block = if let Some(block) = existing {
        ensure!(block.bytes as usize == bytes.len(), "共享内容长度冲突");
        report.reused_blocks += 1;
        block
    } else {
        let compressed = zstd::bulk::compress(bytes, 3)?;
        let block = Block {
            sha256: hash,
            offset: pack.seek(SeekFrom::End(0))?,
            compressed_bytes: compressed.len().try_into()?,
            bytes: bytes.len().try_into()?,
        };
        pack.write_all(&compressed)?;
        report.new_blocks += 1;
        report.new_compressed_bytes += compressed.len() as u64;
        additions.insert(block.sha256.clone(), block.clone());
        block
    };
    blocks.push(block);
    Ok(())
}

/// 调用者持有 owner 的 worker 锁。共享锁串行化 pack/index 发布；未发布尾部
/// 最坏只留下孤块，任何错误都不会改变旧 archive 清单或删旧副本。
pub(crate) fn archive_sealed(root: &Path, seal: &Seal) -> Result<Report> {
    ensure!(
        eligible(root, &seal.source)?,
        "当前恢复入口或未封存文件禁止共享归档"
    );
    let raw = archive::safe_child(root, &seal.source)?;
    let on_disk: Seal = serde_json::from_slice(&fs::read(archive::sidecar(&raw, ".seal.json"))?)?;
    ensure!(*seal == on_disk && seal.schema_version == 1, "封存身份改变");
    let manifest = archive::sidecar(&raw, ".archive.json");
    let previous: Option<Archive> = match fs::read(&manifest) {
        Ok(bytes) => Some(serde_json::from_slice(&bytes)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    if let Some(previous) = &previous {
        ensure!(previous.seal == *seal, "原归档身份改变");
        if previous.format == Format::SharedStateV1 {
            archive::verify(root, previous)?;
            return Ok(Report::default());
        }
        archive::verify(root, previous)?;
    }
    let directory = root.join(STORE);
    fs::create_dir_all(directory.join("retired"))?;
    let directory = store(root)?;
    let _shared = DirectoryLock::acquire(directory.join("writer.lock"))?;
    let recipe_path = archive::sidecar(&raw, ".pmshared");
    // recipe 已发布但切换清单前崩溃：直接验证并续发原 recipe，不重新选块偏移。
    // 因而即使写入索引丢失/重建，也不依赖它完成既有 recipe 的发布。
    if recipe_path.exists() {
        let value = recipe_archive(&recipe_path, seal)?;
        return finish_publication(root, &directory, &raw, previous, value, Report::default());
    }
    let mut pack = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(directory.join("blocks.pack"))?;
    let mut input = BufReader::new(crate::input::open(&raw)?.reader);
    let mut report = Report::default();
    let mut blocks = Vec::new();
    let mut additions = BTreeMap::new();
    let mut chunk = Vec::with_capacity(MAX_BLOCK);
    let mut hash = 0u64;
    let mut buffer = [0; 65536];
    loop {
        let n = input.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        for byte in &buffer[..n] {
            chunk.push(*byte);
            hash = hash.wrapping_shl(1).wrapping_add(GEAR[*byte as usize]);
            if chunk.len() == MAX_BLOCK || (chunk.len() >= MIN_BLOCK && hash & CUT_MASK == 0) {
                append_block(
                    &directory,
                    &mut pack,
                    &chunk,
                    &mut blocks,
                    &mut additions,
                    &mut report,
                )?;
                chunk.clear();
                hash = 0;
            }
        }
    }
    if !chunk.is_empty() {
        append_block(
            &directory,
            &mut pack,
            &chunk,
            &mut blocks,
            &mut additions,
            &mut report,
        )?;
    }
    pack.sync_all()?;
    sync_parent(&directory.join("blocks.pack"))?;
    publish_index(&directory, &additions)?;
    let recipe = serde_json::to_vec(&Recipe {
        schema_version: 1,
        seal: seal.clone(),
        blocks,
    })?;
    atomic_write(&recipe_path, &recipe, false)?;
    let value = recipe_archive(&recipe_path, seal)?;
    finish_publication(root, &directory, &raw, previous, value, report)
}
fn recipe_archive(recipe_path: &Path, seal: &Seal) -> Result<Archive> {
    Ok(Archive {
        seal: seal.clone(),
        compressed: recipe_path.file_name().unwrap().to_str().unwrap().into(),
        compressed_bytes: fs::metadata(recipe_path)?.len(),
        compressed_sha256: sha256_file(recipe_path)?,
        format: Format::SharedStateV1,
    })
}
fn finish_publication(
    root: &Path,
    directory: &Path,
    raw: &Path,
    previous: Option<Archive>,
    value: Archive,
    mut report: Report,
) -> Result<Report> {
    let seal = &value.seal;
    let manifest = archive::sidecar(raw, ".archive.json");
    archive::verify(root, &value)?;
    ensure!(eligible(root, &seal.source)?, "发布前恢复保护范围改变");
    let retired_path = directory
        .join("retired")
        .join(format!("{}.json", seal.source));
    let retired = serde_json::to_vec(&Retired {
        schema_version: 1,
        seal: seal.clone(),
        archive: previous,
    })?;
    if retired_path.exists() {
        ensure!(fs::read(&retired_path)? == retired, "旧归档回收记录冲突");
    } else {
        atomic_write(&retired_path, &retired, false)?;
    }
    atomic_write(&manifest, &serde_json::to_vec(&value)?, manifest.exists())?;
    report.processed = 1;
    report.logical_bytes = seal.bytes;
    report.recipe_bytes = value.compressed_bytes;
    Ok(report)
}

fn candidates(root: &Path, shared: bool) -> Result<(Vec<Seal>, usize)> {
    let excluded = protected(root)?;
    let mut result = Vec::new();
    let skipped = excluded.len();
    for entry in fs::read_dir(root)? {
        let path = entry?.path();
        let Some(name) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix(".seal.json"))
        else {
            continue;
        };
        if !state_name(name) {
            continue;
        }
        if excluded.contains(name) {
            continue;
        }
        let raw = archive::safe_child(root, name)?;
        let seal: Seal = serde_json::from_slice(&fs::read(&path)?)?;
        ensure!(
            seal.source == name && seal.schema_version == 1,
            "历史封存身份不匹配"
        );
        let manifest = archive::sidecar(&raw, ".archive.json");
        let current = match fs::read(manifest) {
            Ok(bytes) => Some(serde_json::from_slice::<Archive>(&bytes)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        if current
            .as_ref()
            .is_some_and(|a| a.format == Format::SharedStateV1)
            == shared
        {
            result.push(seal);
        }
    }
    result.sort_by(|a, b| a.source.cmp(&b.source));
    Ok((result, skipped))
}

#[derive(Clone, Copy)]
pub enum Action {
    Migrate,
    Verify,
    Cleanup,
}

/// 默认 dry-run；预算按原逻辑文件计。只有显式 execute 才允许创建 pack 或回收副本。
pub fn maintain(root: &Path, action: Action, max_files: usize, execute: bool) -> Result<Report> {
    maintain_after(root, action, max_files, execute, None)
}

pub fn maintain_after(
    root: &Path,
    action: Action,
    max_files: usize,
    execute: bool,
    after_source: Option<&str>,
) -> Result<Report> {
    ensure!(max_files > 0, "共享归档文件预算必须为正");
    let root = root.canonicalize()?;
    let is_migration = matches!(action, Action::Migrate);
    let (mut items, protected_files) = candidates(&root, !is_migration)?;
    items.retain(|seal| after_source.is_none_or(|after| seal.source.as_str() > after));
    if matches!(action, Action::Cleanup) {
        items.retain(|seal| {
            root.join(&seal.source).exists()
                || root
                    .join(STORE)
                    .join("retired")
                    .join(format!("{}.json", seal.source))
                    .exists()
        });
    }
    let mut report = Report {
        dry_run: !execute,
        candidates: items.len(),
        protected_files,
        ..Report::default()
    };
    if !execute {
        return Ok(report);
    }
    fs::create_dir_all(root.join(".archive"))?;
    let _worker = DirectoryLock::acquire(root.join(".archive/worker.lock"))?;
    for seal in items.into_iter().take(max_files) {
        report.last_source = Some(seal.source.clone());
        ensure!(eligible(&root, &seal.source)?, "维护时恢复保护范围改变");
        if is_migration {
            let added = archive_sealed(&root, &seal)?;
            report.processed += added.processed;
            report.logical_bytes += added.logical_bytes;
            report.new_blocks += added.new_blocks;
            report.reused_blocks += added.reused_blocks;
            report.new_compressed_bytes += added.new_compressed_bytes;
            report.recipe_bytes += added.recipe_bytes;
            continue;
        }
        let raw = archive::safe_child(&root, &seal.source)?;
        let current: Archive =
            serde_json::from_slice(&fs::read(archive::sidecar(&raw, ".archive.json"))?)?;
        ensure!(
            current.format == Format::SharedStateV1 && current.seal == seal,
            "共享归档身份改变"
        );
        archive::verify(&root, &current)?;
        if matches!(action, Action::Cleanup) {
            let retired_path = root
                .join(STORE)
                .join("retired")
                .join(format!("{}.json", seal.source));
            let previous = match fs::read(&retired_path) {
                Ok(bytes) => Some(serde_json::from_slice::<Retired>(&bytes)?),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            if let Some(previous) = &previous {
                ensure!(
                    previous.schema_version == 1 && previous.seal == seal,
                    "旧副本回收记录身份不匹配"
                );
                if let Some(old) = &previous.archive {
                    ensure!(
                        old.seal == seal && old.format != Format::SharedStateV1,
                        "旧副本身份不匹配"
                    );
                    let path = archive::safe_child(&root, &old.compressed)?;
                    if path.exists() {
                        archive::verify(&root, old)?;
                    }
                }
            }
            if raw.exists() {
                archive::verify_reader(crate::compact::open(&raw, true)?, &seal)?;
            }
            // 所有校验完成后才删除；中途中断可安全重复，seal/recipe 始终保留。
            let mut obsolete = vec![raw];
            if let Some(old) = previous.and_then(|p| p.archive) {
                obsolete.push(archive::safe_child(&root, &old.compressed)?);
            }
            for path in obsolete {
                match fs::metadata(&path) {
                    Ok(meta) => {
                        fs::remove_file(&path)?;
                        sync_parent(&path)?;
                        report.removed_files += 1;
                        report.reclaimed_bytes += meta.len();
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            if retired_path.exists() {
                fs::remove_file(&retired_path)?;
                sync_parent(&retired_path)?;
            }
        }
        report.processed += 1;
        report.logical_bytes += seal.bytes;
    }
    Ok(report)
}

/// 输出到新的独立路径，完整验证后发布；永不覆盖现有热入口或用户文件。
pub fn materialize(input: &Path, output: &Path) -> Result<()> {
    ensure!(!output.exists(), "物化输出已存在");
    let input = crate::input::open(input)?;
    let identity = PathBuf::from(&input.identity);
    ensure!(
        archive::sidecar(&identity, ".seal.json").is_file()
            || archive::sidecar(&identity, ".archive.json").is_file(),
        "只允许物化已封存文件"
    );
    ensure!(
        !output
            .parent()
            .ok_or_else(|| anyhow::anyhow!("物化输出缺少父目录"))?
            .canonicalize()?
            .starts_with(identity.parent().unwrap()),
        "物化输出必须位于原 stateDir 之外"
    );
    let temporary = temporary_path(output);
    let mut reader = input.reader;
    let mut file = new_file(&temporary)?;
    io::copy(&mut reader, &mut file)?;
    file.sync_all()?;
    drop(file);
    publish_immutable(&temporary, output)?;
    Ok(())
}
