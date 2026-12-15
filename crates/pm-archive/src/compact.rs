//! 有界词法字典日志：每条完整记录独立校验，精确恢复 JSONL 字节。
use crate::capture_ids;
use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, BufReader, Cursor, Read, Seek, Write},
    path::Path,
};

pub const MAGIC: &[u8; 8] = b"PMCAP\0\x01\n";
const ARCHIVE_MAGIC: &[u8; 8] = b"PMCAR\0\x01\n";
const MAX_LINE: usize = 8 * 1024 * 1024;
const MAX_FRAME: usize = 16 * 1024 * 1024;
const MAX_TEMPLATES: usize = 256;
const MAX_VALUES: usize = 4096;
const MAX_DICTIONARY: usize = 4 * 1024 * 1024;
const HEADER: usize = 24;

fn varint(mut value: u64, output: &mut Vec<u8>) {
    while value >= 128 {
        output.push(value as u8 | 128);
        value >>= 7;
    }
    output.push(value as u8);
}
fn number(input: &mut &[u8]) -> Result<u64> {
    let mut value = 0;
    for shift in (0..70).step_by(7) {
        let byte = take(input, 1)?[0];
        ensure!(shift < 63 || byte <= 1, "紧凑整数溢出");
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    anyhow::bail!("紧凑整数过长")
}
fn take<'a>(input: &mut &'a [u8], length: usize) -> Result<&'a [u8]> {
    ensure!(length <= input.len(), "紧凑记录被截断");
    let (value, rest) = input.split_at(length);
    *input = rest;
    Ok(value)
}
fn blob(value: &[u8], output: &mut Vec<u8>) {
    varint(value.len() as u64, output);
    output.extend_from_slice(value);
}
fn bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let length = usize::try_from(number(input)?)?;
    take(input, length)
}
fn zigzag(value: i64) -> u64 {
    ((value as u64) << 1) ^ ((value >> 63) as u64)
}
fn unzigzag(value: u64) -> i64 {
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

#[derive(Default)]
struct Template {
    fragments: Vec<Vec<u8>>,
    integers: Vec<Option<i64>>,
}
#[derive(Default)]
pub struct Encoder {
    templates: HashMap<String, usize>,
    integers: Vec<Vec<Option<i64>>>,
    values: HashMap<Vec<u8>, usize>,
    dictionary_bytes: usize,
}
impl Encoder {
    /// 状态只在完整帧写入成功后继续使用；写入失败的宿主必须停止该文件。
    pub fn encode(&mut self, line: &[u8]) -> Result<Vec<u8>> {
        // 单帧编码只借用当前行，只有压缩后的 ID 和新字典项需要分配。
        let row = crate::columnar::split_capture::<std::borrow::Cow<'_, [u8]>>(line)?;
        let mut payload = Vec::new();
        // 字典重置与当前记录同帧提交，不需要依赖另一个尚未写完的定义帧。
        let reset =
            self.templates.len() >= MAX_TEMPLATES || self.dictionary_bytes >= MAX_DICTIONARY;
        if reset {
            *self = Self::default();
        }
        payload.push(u8::from(reset));
        let template = if let Some(index) = self.templates.get(&row.template) {
            varint((*index as u64) << 1, &mut payload);
            *index
        } else {
            let index = self.templates.len();
            varint(((index as u64) << 1) | 1, &mut payload);
            blob(row.template.as_bytes(), &mut payload);
            self.dictionary_bytes += row.template.len();
            self.templates.insert(row.template, index);
            self.integers.push(vec![None; row.values.len()]);
            index
        };
        for (column, value) in row.values.iter().enumerate() {
            let value = value.as_ref();
            if let Some(packed) = value.strip_prefix(capture_ids::PACKED) {
                payload.push(capture_ids::TAG);
                blob(packed, &mut payload);
                continue;
            }
            let integer = std::str::from_utf8(value)
                .ok()
                .and_then(|s| (s != "-0").then(|| s.parse::<i64>().ok()).flatten());
            if let Some(value) = integer {
                let previous = &mut self.integers[template][column];
                if let Some(delta) = previous.and_then(|n| value.checked_sub(n)) {
                    payload.push(3);
                    varint(zigzag(delta), &mut payload);
                } else {
                    payload.push(2);
                    varint(zigzag(value), &mut payload);
                }
                *previous = Some(value);
            } else if let Some(index) = self.values.get(value) {
                payload.push(1);
                varint(*index as u64, &mut payload);
            } else {
                // 高频身份、短数值词法适合字典；近乎唯一的哈希身份保持字面值。
                let intern = self.values.len() < MAX_VALUES
                    && value.len() <= 1024
                    && !value.contains(&b':')
                    && self.dictionary_bytes + value.len() < MAX_DICTIONARY;
                payload.push(if intern { 4 } else { 0 });
                blob(value, &mut payload);
                if intern {
                    self.values.insert(value.to_vec(), self.values.len());
                    self.dictionary_bytes += value.len();
                }
            }
        }
        ensure!(payload.len() <= MAX_FRAME, "紧凑记录超过帧上限");
        let mut output = Vec::with_capacity(HEADER + payload.len());
        output.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        output.extend_from_slice(&(line.len() as u32).to_le_bytes());
        let header_hash = Sha256::digest(&output);
        let mut hash = Sha256::new();
        hash.update(&output);
        hash.update(&payload);
        output.extend_from_slice(&header_hash[..8]);
        output.extend_from_slice(&hash.finalize()[..8]);
        output.extend_from_slice(&payload);
        Ok(output)
    }
}

#[derive(Default)]
struct Decoder {
    templates: Vec<Template>,
    values: Vec<Vec<u8>>,
    dictionary_bytes: usize,
}
impl Decoder {
    fn decode(&mut self, mut input: &[u8], expected: usize) -> Result<Vec<u8>> {
        let reset = take(&mut input, 1)?[0];
        ensure!(reset <= 1, "未知字典重置标志");
        if reset == 1 {
            *self = Self::default();
        }
        let code = number(&mut input)?;
        let index = usize::try_from(code >> 1)?;
        if code & 1 == 1 {
            ensure!(
                index == self.templates.len() && index < MAX_TEMPLATES,
                "模板编号越界"
            );
            let raw = bytes(&mut input)?;
            let fragments: Vec<String> = serde_json::from_slice(raw)?;
            ensure!(
                !fragments.is_empty() && fragments.len() <= 257,
                "模板宽度非法"
            );
            self.dictionary_bytes += raw.len();
            self.templates.push(Template {
                integers: vec![None; fragments.len() - 1],
                fragments: fragments.into_iter().map(String::into_bytes).collect(),
            });
        }
        let template = self
            .templates
            .get_mut(index)
            .ok_or_else(|| anyhow::anyhow!("缺少模板定义"))?;
        let mut output = Vec::with_capacity(expected);
        let mut omitted = None;
        for (i, fragment) in template.fragments.iter().enumerate() {
            output.extend_from_slice(fragment);
            if i < template.integers.len() {
                match take(&mut input, 1)?[0] {
                    0 => output.extend_from_slice(bytes(&mut input)?),
                    1 => {
                        let id = usize::try_from(number(&mut input)?)?;
                        output.extend_from_slice(
                            self.values
                                .get(id)
                                .ok_or_else(|| anyhow::anyhow!("缺少值字典定义"))?,
                        );
                    }
                    tag @ (2 | 3) => {
                        let n = unzigzag(number(&mut input)?);
                        let value = if tag == 3 {
                            template.integers[i]
                                .and_then(|p| p.checked_add(n))
                                .ok_or_else(|| anyhow::anyhow!("整数差分缺少基准或溢出"))?
                        } else {
                            n
                        };
                        template.integers[i] = Some(value);
                        output.extend_from_slice(value.to_string().as_bytes());
                    }
                    4 => {
                        let value = bytes(&mut input)?;
                        ensure!(
                            self.values.len() < MAX_VALUES && value.len() <= 1024,
                            "值字典超过上限"
                        );
                        self.dictionary_bytes += value.len();
                        self.values.push(value.to_vec());
                        output.extend_from_slice(value);
                    }
                    capture_ids::TAG => {
                        let value = capture_ids::unpack(bytes(&mut input)?)?;
                        capture_ids::append_value(&mut output, &value, &mut omitted)?;
                    }
                    _ => anyhow::bail!("未知值编码"),
                }
            }
            ensure!(output.len() <= MAX_LINE, "重建记录过大");
        }
        ensure!(
            self.dictionary_bytes <= MAX_DICTIONARY + MAX_FRAME,
            "字典超过内存上限"
        );
        capture_ids::restore_binance(&mut output, 0, omitted)?;
        ensure!(
            input.is_empty() && output.len() == expected && output.last() == Some(&b'\n'),
            "紧凑记录长度/尾部不一致"
        );
        Ok(output)
    }
}

/// 活跃读取仅暴露完整且校验通过的帧；不完整末帧保持位置供后续重试。
pub struct Reader<R> {
    source: R,
    decoder: Decoder,
    header: Vec<u8>,
    payload: Vec<u8>,
    pending: Cursor<Vec<u8>>,
    strict: bool,
    header_size: usize,
    pub physical_bytes: u64,
    pub logical_bytes: u64,
}
impl<R: Read> Reader<R> {
    pub fn new(mut source: R, strict: bool) -> Result<Self> {
        let mut magic = [0; 8];
        source.read_exact(&mut magic)?;
        ensure!(
            &magic == MAGIC || (strict && &magic == ARCHIVE_MAGIC),
            "未知紧凑采集格式或文件头不完整"
        );
        let header_size = if &magic == MAGIC { HEADER } else { 8 };
        Ok(Self {
            source,
            decoder: Decoder::default(),
            header: Vec::new(),
            payload: Vec::new(),
            pending: Cursor::new(Vec::new()),
            strict,
            header_size,
            physical_bytes: 8,
            logical_bytes: 0,
        })
    }
    fn fill(source: &mut R, output: &mut Vec<u8>, length: usize) -> io::Result<bool> {
        while output.len() < length {
            let before = output.len();
            output.resize(length, 0);
            match source.read(&mut output[before..]) {
                Ok(0) => {
                    output.truncate(before);
                    return Ok(false);
                }
                Ok(n) => output.truncate(before + n),
                Err(error) => {
                    output.truncate(before);
                    return Err(error);
                }
            }
        }
        Ok(true)
    }
    fn advance(&mut self) -> Result<bool> {
        if !Self::fill(&mut self.source, &mut self.header, self.header_size)? {
            ensure!(
                !self.strict || self.header.is_empty(),
                "封存文件末帧头被截断"
            );
            return Ok(false);
        }
        if self.header_size == HEADER {
            ensure!(
                Sha256::digest(&self.header[..8])[..8] == self.header[8..16],
                "紧凑帧头校验失败"
            );
        }
        let size = u32::from_le_bytes(self.header[..4].try_into()?) as usize;
        let logical = u32::from_le_bytes(self.header[4..8].try_into()?) as usize;
        ensure!(
            size > 0 && size <= MAX_FRAME && logical > 0 && logical <= MAX_LINE,
            "帧长度越界"
        );
        if !Self::fill(&mut self.source, &mut self.payload, size)? {
            ensure!(!self.strict, "封存文件末帧被截断");
            return Ok(false);
        }
        if self.header_size == HEADER {
            let mut hash = Sha256::new();
            hash.update(&self.header[..8]);
            hash.update(&self.payload);
            ensure!(
                hash.finalize()[..8] == self.header[16..],
                "紧凑帧校验失败，禁止截断掩盖正文损坏"
            );
        }
        self.pending = Cursor::new(self.decoder.decode(&self.payload, logical)?);
        self.physical_bytes += (self.header_size + size) as u64;
        self.logical_bytes += logical as u64;
        self.header.clear();
        self.payload.clear();
        Ok(true)
    }
}
impl<R: Read> Read for Reader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        loop {
            let n = self.pending.read(buffer)?;
            if n > 0 {
                return Ok(n);
            }
            if !self.advance().map_err(io::Error::other)? {
                return Ok(0);
            }
        }
    }
}
pub fn is_compact(path: &Path) -> bool {
    path.extension().is_some_and(|e| e == "pmcap")
}
pub fn open(path: &Path, strict: bool) -> Result<Box<dyn Read>> {
    let file = BufReader::new(File::open(path)?);
    if is_compact(path) {
        Ok(Box::new(Reader::new(file, strict)?))
    } else {
        Ok(Box::new(file))
    }
}
/// 仅在持有流写锁时调用；保留全部完整帧，只截断未完成的末帧。
pub fn recover(path: &Path) -> Result<u64> {
    let mut reader = Reader::new(BufReader::new(File::open(path)?), false)?;
    io::copy(&mut reader, &mut io::sink())?;
    let file = OpenOptions::new().write(true).open(path)?;
    let removed = file.metadata()?.len() - reader.physical_bytes;
    if removed > 0 {
        file.set_len(reader.physical_bytes)?;
        file.sync_all()?;
    }
    Ok(removed)
}
pub fn logical_len(path: &Path) -> Result<u64> {
    let mut reader = Reader::new(BufReader::new(File::open(path)?), false)?;
    io::copy(&mut reader, &mut io::sink())?;
    Ok(reader.logical_bytes)
}

/// 封存归档已有整文件SHA256；不重复存储近乎不可压缩的逐帧校验值。
pub fn pack(input: &Path, output: &mut impl Write) -> Result<()> {
    let mut reader = BufReader::new(File::open(input)?);
    let mut magic = [0; 8];
    reader.read_exact(&mut magic)?;
    ensure!(&magic == MAGIC, "归档输入不是紧凑采集文件");
    output.write_all(ARCHIVE_MAGIC)?;
    let mut decoder = Decoder::default();
    loop {
        let mut header = Vec::new();
        if !Reader::fill(&mut reader, &mut header, HEADER)? {
            ensure!(header.is_empty(), "归档输入帧头被截断");
            break;
        }
        let length = u32::from_le_bytes(header[..4].try_into()?) as usize;
        ensure!(
            Sha256::digest(&header[..8])[..8] == header[8..16],
            "归档输入帧头校验失败"
        );
        let logical = u32::from_le_bytes(header[4..8].try_into()?) as usize;
        ensure!(
            length > 0 && length <= MAX_FRAME && logical > 0 && logical <= MAX_LINE,
            "归档输入帧过大"
        );
        let mut payload = vec![0; length];
        reader.read_exact(&mut payload)?;
        let mut hash = Sha256::new();
        hash.update(&header[..8]);
        hash.update(&payload);
        ensure!(hash.finalize()[..8] == header[16..], "归档输入帧校验失败");
        decoder.decode(&payload, logical)?;
        output.write_all(&header[..8])?;
        output.write_all(&payload)?;
    }
    Ok(())
}

pub struct Writer {
    file: File,
    encoder: Encoder,
    logical: u64,
    failed: bool,
}
impl Writer {
    pub fn new(mut file: File) -> Result<Self> {
        file.write_all(MAGIC)?;
        file.sync_all()?;
        Ok(Self {
            file,
            encoder: Encoder::default(),
            logical: 0,
            failed: false,
        })
    }
    pub fn append(&mut self, line: &[u8]) -> Result<()> {
        ensure!(!self.failed, "紧凑文件已发生写入错误，必须恢复后重开");
        let frame = match self.encoder.encode(line) {
            Ok(frame) => frame,
            Err(error) => {
                self.failed = true;
                return Err(error);
            }
        };
        if let Err(error) = self.file.write_all(&frame) {
            self.failed = true;
            return Err(error.into());
        }
        self.logical += line.len() as u64;
        Ok(())
    }
    pub fn sync_all(&self) -> io::Result<()> {
        self.file.sync_all()
    }
    pub fn logical_bytes(&self) -> u64 {
        self.logical
    }
    pub fn physical_bytes(&mut self) -> io::Result<u64> {
        self.file.stream_position()
    }
}
