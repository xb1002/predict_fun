//! 封存时按模板与值列组织有界块；顺序索引精确恢复混合事件流。
use crate::capture_ids;
use anyhow::{Result, ensure};
use std::{
    collections::HashMap,
    fs::File,
    io::{self, BufRead, BufReader, Cursor, Read, Write},
    path::Path,
};

const MAGIC: &[u8; 8] = b"PMCOL\0\x01\n";
const MAX_LINE: usize = 8 * 1024 * 1024;
const BLOCK_BYTES: usize = 8 * 1024 * 1024;
const BLOCK_ROWS: usize = 8192;
const MAX_BODY: usize = 40 * 1024 * 1024;

fn uint(mut n: u64, out: &mut Vec<u8>) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}
fn take<'a>(src: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    ensure!(n <= src.len(), "列式块被截断");
    let (a, b) = src.split_at(n);
    *src = b;
    Ok(a)
}
fn read_uint(src: &mut &[u8]) -> Result<u64> {
    let mut n = 0;
    for shift in (0..70).step_by(7) {
        let b = take(src, 1)?[0];
        ensure!(shift < 63 || b <= 1, "列式整数溢出");
        n |= u64::from(b & 127) << shift;
        if b < 128 {
            return Ok(n);
        }
    }
    anyhow::bail!("列式整数过长")
}
fn blob(value: &[u8], out: &mut Vec<u8>) {
    uint(value.len() as u64, out);
    out.extend_from_slice(value);
}
fn read_blob<'a>(src: &mut &'a [u8]) -> Result<&'a [u8]> {
    let n = usize::try_from(read_uint(src)?)?;
    take(src, n)
}
fn integer(value: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(value).ok()?;
    (s != "-0").then(|| s.parse::<i64>().ok()).flatten()
}
fn zigzag(n: i64) -> u64 {
    ((n as u64) << 1) ^ ((n >> 63) as u64)
}
fn unzigzag(n: u64) -> i64 {
    ((n >> 1) as i64) ^ -((n & 1) as i64)
}

fn encode_column(values: impl Iterator<Item = Vec<u8>>) -> Vec<u8> {
    let mut out = Vec::new();
    let mut previous = None;
    let mut dictionary = HashMap::new();
    for value in values {
        if let Some(packed) = value.strip_prefix(capture_ids::PACKED) {
            out.push(capture_ids::TAG);
            blob(packed, &mut out);
        } else if let Some(n) = integer(&value) {
            if let Some(delta) = previous.and_then(|p: i64| n.checked_sub(p)) {
                out.push(3);
                uint(zigzag(delta), &mut out);
            } else {
                out.push(2);
                uint(zigzag(n), &mut out);
            }
            previous = Some(n);
        } else if let Some(id) = dictionary.get(&value) {
            out.push(1);
            uint(*id, &mut out);
        } else if dictionary.len() < 4096 && value.len() <= 1024 {
            out.push(4);
            blob(&value, &mut out);
            dictionary.insert(value, dictionary.len() as u64);
        } else {
            out.push(0);
            blob(&value, &mut out);
        }
    }
    out
}
fn decode_column(mut src: &[u8], rows: usize, remaining: &mut usize) -> Result<Vec<Vec<u8>>> {
    let mut result = Vec::with_capacity(rows);
    let mut previous = None;
    let mut dictionary: Vec<Vec<u8>> = Vec::new();
    for _ in 0..rows {
        let value = match take(&mut src, 1)?[0] {
            0 => read_blob(&mut src)?.to_vec(),
            1 => {
                let id = usize::try_from(read_uint(&mut src)?)?;
                dictionary
                    .get(id)
                    .ok_or_else(|| anyhow::anyhow!("列字典编号缺失"))?
                    .clone()
            }
            tag @ (2 | 3) => {
                let n = unzigzag(read_uint(&mut src)?);
                let value = if tag == 3 {
                    previous
                        .and_then(|p: i64| p.checked_add(n))
                        .ok_or_else(|| anyhow::anyhow!("列差分溢出或缺少基准"))?
                } else {
                    n
                };
                previous = Some(value);
                value.to_string().into_bytes()
            }
            4 => {
                let value = read_blob(&mut src)?;
                ensure!(dictionary.len() < 4096 && value.len() <= 1024, "列字典超限");
                dictionary.push(value.to_vec());
                value.to_vec()
            }
            capture_ids::TAG => capture_ids::unpack(read_blob(&mut src)?)?,
            _ => anyhow::bail!("未知列值编码"),
        };
        *remaining = remaining
            .checked_sub(value.len())
            .ok_or_else(|| anyhow::anyhow!("列重建数据超限"))?;
        result.push(value);
    }
    ensure!(src.is_empty(), "列含多余数据");
    Ok(result)
}

pub fn write(input: &Path, output: &Path) -> Result<()> {
    let mut reader = BufReader::new(crate::compact::open(input, true)?);
    let mut file = crate::files::new_file(output)?;
    file.write_all(MAGIC)?;
    loop {
        let mut ids = HashMap::new();
        let mut groups: Vec<(String, Vec<crate::columnar::Row>)> = Vec::new();
        let mut order = Vec::new();
        let mut logical = 0;
        while order.len() < BLOCK_ROWS && logical < BLOCK_BYTES {
            let mut line = Vec::new();
            (&mut reader)
                .take((MAX_LINE + 1) as u64)
                .read_until(b'\n', &mut line)?;
            if line.is_empty() {
                break;
            }
            let row = crate::columnar::split_capture(&line)?;
            logical += line.len();
            let id = if let Some(id) = ids.get(&row.template) {
                *id
            } else {
                let id = groups.len();
                ids.insert(row.template.clone(), id);
                groups.push((row.template.clone(), Vec::new()));
                id
            };
            order.push(id);
            groups[id].1.push(row);
        }
        if order.is_empty() {
            break;
        }
        let mut body = Vec::new();
        uint(groups.len() as u64, &mut body);
        for (template, rows) in &groups {
            blob(template.as_bytes(), &mut body);
            uint(rows.len() as u64, &mut body);
        }
        for id in &order {
            uint(*id as u64, &mut body);
        }
        for (_, rows) in &groups {
            for col in 0..rows[0].values.len() {
                let encoded = encode_column(rows.iter().map(|row| row.values[col].clone()));
                blob(&encoded, &mut body);
            }
        }
        ensure!(body.len() <= MAX_BODY, "列式块超过内存上限");
        let packed = zstd::bulk::compress(&body, 6)?;
        file.write_all(&(packed.len() as u32).to_le_bytes())?;
        file.write_all(&(body.len() as u32).to_le_bytes())?;
        file.write_all(&(logical as u32).to_le_bytes())?;
        file.write_all(&(order.len() as u32).to_le_bytes())?;
        file.write_all(&packed)?;
    }
    file.sync_all()?;
    Ok(())
}

pub struct Reader {
    source: BufReader<File>,
    pending: Cursor<Vec<u8>>,
}
impl Reader {
    pub fn open(path: &Path) -> Result<Self> {
        let mut source = BufReader::new(File::open(path)?);
        let mut magic = [0; 8];
        source.read_exact(&mut magic)?;
        ensure!(&magic == MAGIC, "未知采集列式格式");
        Ok(Self {
            source,
            pending: Cursor::new(Vec::new()),
        })
    }
    fn advance(&mut self) -> Result<bool> {
        let mut header = [0; 16];
        if self.source.read(&mut header[..1])? == 0 {
            return Ok(false);
        }
        self.source.read_exact(&mut header[1..])?;
        let size = u32::from_le_bytes(header[..4].try_into()?) as usize;
        let decoded = u32::from_le_bytes(header[4..8].try_into()?) as usize;
        let logical = u32::from_le_bytes(header[8..12].try_into()?) as usize;
        let rows = u32::from_le_bytes(header[12..16].try_into()?) as usize;
        ensure!(
            size > 0
                && size <= MAX_BODY
                && decoded <= MAX_BODY
                && logical <= BLOCK_BYTES + MAX_LINE
                && rows > 0
                && rows <= BLOCK_ROWS,
            "列式块长度越界"
        );
        let mut packed = vec![0; size];
        self.source.read_exact(&mut packed)?;
        let body = zstd::bulk::decompress(&packed, decoded)?;
        ensure!(body.len() == decoded, "列式块解压长度不符");
        let mut src = body.as_slice();
        let count = usize::try_from(read_uint(&mut src)?)?;
        ensure!(count > 0 && count <= rows, "列式模板计数非法");
        let mut templates = Vec::new();
        let mut counts = Vec::new();
        for _ in 0..count {
            let fragments: Vec<String> = serde_json::from_slice(read_blob(&mut src)?)?;
            ensure!(
                !fragments.is_empty() && fragments.len() <= 257,
                "列式模板宽度非法"
            );
            templates.push(fragments);
            counts.push(usize::try_from(read_uint(&mut src)?)?);
        }
        ensure!(
            counts.iter().all(|n| *n > 0 && *n <= rows) && counts.iter().sum::<usize>() == rows,
            "列式行计数非法"
        );
        let mut order = Vec::with_capacity(rows);
        let mut observed = vec![0; count];
        for _ in 0..rows {
            let id = usize::try_from(read_uint(&mut src)?)?;
            ensure!(id < count, "顺序索引越界");
            observed[id] += 1;
            order.push(id);
        }
        ensure!(observed == counts, "列式顺序计数不符");
        let mut groups = Vec::new();
        let mut remaining = logical;
        for (i, fragments) in templates.iter().enumerate() {
            let mut columns = Vec::new();
            for _ in 1..fragments.len() {
                columns.push(decode_column(
                    read_blob(&mut src)?,
                    counts[i],
                    &mut remaining,
                )?);
            }
            groups.push(columns);
        }
        ensure!(src.is_empty(), "列式块有多余数据");
        let mut output = Vec::with_capacity(logical);
        let mut positions = vec![0; count];
        for id in order {
            let start = output.len();
            let mut omitted = None;
            for (i, fragment) in templates[id].iter().enumerate() {
                output.extend_from_slice(fragment.as_bytes());
                if i < groups[id].len() {
                    capture_ids::append_value(
                        &mut output,
                        &groups[id][i][positions[id]],
                        &mut omitted,
                    )?;
                }
                ensure!(output.len() <= logical, "列式重建长度越界");
            }
            capture_ids::restore_binance(&mut output, start, omitted)?;
            ensure!(
                output.len() <= logical
                    && output.len() - start <= MAX_LINE
                    && output.last() == Some(&b'\n'),
                "列式重建行非法"
            );
            positions[id] += 1;
        }
        ensure!(output.len() == logical, "列式重建长度不符");
        self.pending = Cursor::new(output);
        Ok(true)
    }
}
impl Read for Reader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        loop {
            let n = self.pending.read(out)?;
            if n > 0 {
                return Ok(n);
            }
            if !self.advance().map_err(io::Error::other)? {
                return Ok(0);
            }
        }
    }
}
