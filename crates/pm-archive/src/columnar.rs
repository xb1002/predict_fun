//! JSON结构模板与值列。只改变存储表示，逐字节恢复原始JSONL，保持源游标和seal。
use anyhow::{Result, ensure};
use arrow_array::{Array, ArrayRef, Int64Array, LargeBinaryArray, LargeStringArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::{
        ArrowWriter,
        arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder},
    },
    basic::{Compression, Encoding, ZstdLevel},
    file::properties::WriterProperties,
    schema::types::ColumnPath,
};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read},
    path::Path,
    sync::Arc,
};

const VERSION: &str = "json-lexical-columns-v1";
const COMPACT_VERSION: &str = "json-lexical-columns-v2";
// 与历史输入读取一致，允许旧累计统计大行完成无损归档。
const MAX_LINE: usize = 32 * 1024 * 1024;
const BATCH_BYTES: usize = 4 * 1024 * 1024;

fn whitespace(bytes: &[u8], pos: &mut usize) {
    while bytes.get(*pos).is_some_and(u8::is_ascii_whitespace) {
        *pos += 1;
    }
}
fn string_end(bytes: &[u8], pos: &mut usize) {
    *pos += 1;
    while *pos < bytes.len() {
        match bytes[*pos] {
            b'\\' => *pos += 2,
            b'"' => {
                *pos += 1;
                break;
            }
            _ => *pos += 1,
        }
    }
}
fn value_end(bytes: &[u8], pos: &mut usize) {
    match bytes[*pos] {
        b'"' => string_end(bytes, pos),
        b'{' | b'[' => {
            let mut depth = 0;
            loop {
                match bytes[*pos] {
                    b'"' => {
                        string_end(bytes, pos);
                        continue;
                    }
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => depth -= 1,
                    _ => {}
                }
                *pos += 1;
                if depth == 0 {
                    break;
                }
            }
        }
        _ => {
            while bytes
                .get(*pos)
                .is_some_and(|b| !b.is_ascii_whitespace() && !b",]}".contains(b))
            {
                *pos += 1;
            }
        }
    }
}
fn ranges(
    bytes: &[u8],
    pos: &mut usize,
    depth: usize,
    max_depth: usize,
    result: &mut Vec<(usize, usize)>,
) {
    whitespace(bytes, pos);
    let start = *pos;
    if bytes[*pos] == b'{' && depth < max_depth {
        *pos += 1;
        whitespace(bytes, pos);
        if bytes[*pos] == b'}' {
            *pos += 1;
            result.push((start, *pos));
            return;
        }
        loop {
            whitespace(bytes, pos);
            string_end(bytes, pos);
            whitespace(bytes, pos);
            *pos += 1; // 已通过serde边界校验的冒号。
            ranges(bytes, pos, depth + 1, max_depth, result);
            whitespace(bytes, pos);
            let end = bytes[*pos] == b'}';
            *pos += 1;
            if end {
                break;
            }
        }
    } else {
        value_end(bytes, pos);
        result.push((start, *pos));
    }
}
pub(crate) struct Row<V = Vec<u8>> {
    pub(crate) template: String,
    pub(crate) values: Vec<V>,
}
pub(crate) fn split(bytes: &[u8], compact: bool) -> Result<Row> {
    split_impl(bytes, compact, false)
}

pub(crate) fn split_capture<'a, V: From<&'a [u8]> + From<Vec<u8>>>(
    bytes: &'a [u8],
) -> Result<Row<V>> {
    split_impl(bytes, true, true)
}

fn split_impl<'a, V: From<&'a [u8]> + From<Vec<u8>>>(
    bytes: &'a [u8],
    compact: bool,
    encode_capture_ids: bool,
) -> Result<Row<V>> {
    ensure!(
        bytes.len() <= MAX_LINE && bytes.last() == Some(&b'\n'),
        "列式输入行过大或未完整封存"
    );
    // 只验证词法，不再分配完整Value树；原字节才是无损存储的真值。
    std::str::from_utf8(bytes)?;
    let _: serde::de::IgnoredAny = serde_json::from_slice(bytes)?;
    let mut leaves = vec![];
    ranges(bytes, &mut 0, 0, if compact { 6 } else { 3 }, &mut leaves);
    // 对异常宽的对象保留整体值，避免无界列数；字典/Zstd仍压缩结构。
    if leaves.len() > 256 {
        leaves = vec![(0, bytes.len() - 1)];
    }
    let mut packed = if encode_capture_ids {
        crate::capture_ids::pack(bytes, &leaves)
    } else {
        None
    };
    let mut fragments = Vec::with_capacity(leaves.len() + 1);
    let mut values = Vec::with_capacity(leaves.len());
    let mut start = 0;
    for (column, (a, b)) in leaves.into_iter().enumerate() {
        fragments.push(std::str::from_utf8(&bytes[start..a])?);
        values.push(match packed.take_if(|(index, _)| *index == column) {
            Some((_, value)) => V::from(value),
            None => V::from(&bytes[a..b]),
        });
        start = b;
    }
    fragments.push(std::str::from_utf8(&bytes[start..])?);
    Ok(Row {
        template: serde_json::to_string(&fragments)?,
        values,
    })
}
fn next(reader: &mut impl BufRead) -> Result<Option<Vec<u8>>> {
    let mut bytes = vec![];
    (&mut *reader)
        .take((MAX_LINE + 1) as u64)
        .read_until(b'\n', &mut bytes)?;
    ensure!(bytes.len() <= MAX_LINE, "归档行超过32MiB");
    Ok((!bytes.is_empty()).then_some(bytes))
}
pub fn write(input: &Path, output: &Path) -> Result<()> {
    write_impl(input, output, false)
}

/// v2 深入拆开 envelope；仅规范整数使用差分编码，其他值保留原词法。
pub fn write_compact(input: &Path, output: &Path) -> Result<()> {
    write_impl(input, output, true)
}

fn integer(bytes: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(bytes).ok()?;
    let number: i64 = text.parse().ok()?;
    (number.to_string() == text).then_some(number)
}

fn write_impl(input: &Path, output: &Path, compact: bool) -> Result<()> {
    let mut reader = BufReader::new(File::open(input)?);
    let mut columns = 1;
    while let Some(bytes) = next(&mut reader)? {
        columns = columns.max(split(&bytes, compact)?.values.len());
    }
    let mut fields = vec![Field::new("template", DataType::LargeUtf8, false)];
    for i in 0..columns {
        fields.push(Field::new(
            format!("value_{i:03}"),
            DataType::LargeBinary,
            true,
        ));
        if compact {
            fields.push(Field::new(format!("integer_{i:03}"), DataType::Int64, true));
        }
    }
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        [(
            "pm_archive_codec".into(),
            if compact { COMPACT_VERSION } else { VERSION }.into(),
        )]
        .into(),
    ));
    let row_limit = if compact { 8192 } else { 512 };
    let byte_limit = if compact {
        8 * 1024 * 1024
    } else {
        BATCH_BYTES
    };
    let mut props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(if compact {
            6
        } else {
            3
        })?))
        .set_dictionary_enabled(true)
        .set_max_row_group_size(row_limit);
    if compact {
        for i in 0..columns {
            let path = ColumnPath::from(format!("integer_{i:03}"));
            props = props
                .set_column_dictionary_enabled(path.clone(), false)
                .set_column_encoding(path, Encoding::DELTA_BINARY_PACKED);
        }
    }
    let mut writer = ArrowWriter::try_new(
        crate::files::new_file(output)?,
        schema.clone(),
        Some(props.build()),
    )?;
    let mut reader = BufReader::new(File::open(input)?);
    loop {
        let mut rows = vec![];
        let mut size = 0;
        while rows.len() < row_limit && size < byte_limit {
            let Some(bytes) = next(&mut reader)? else {
                break;
            };
            size += bytes.len();
            rows.push(split(&bytes, compact)?);
        }
        if rows.is_empty() {
            break;
        }
        let mut arrays: Vec<ArrayRef> = vec![Arc::new(LargeStringArray::from(
            rows.iter().map(|r| r.template.as_str()).collect::<Vec<_>>(),
        ))];
        for i in 0..columns {
            arrays.push(Arc::new(LargeBinaryArray::from(
                rows.iter()
                    .map(|r| {
                        r.values
                            .get(i)
                            .filter(|v| !compact || integer(v).is_none())
                            .map(Vec::as_slice)
                    })
                    .collect::<Vec<_>>(),
            )));
            if compact {
                arrays.push(Arc::new(Int64Array::from(
                    rows.iter()
                        .map(|r| r.values.get(i).and_then(|v| integer(v)))
                        .collect::<Vec<_>>(),
                )));
            }
        }
        writer.write(&RecordBatch::try_new(schema.clone(), arrays)?)?;
        // 每个有界批次即一个row group，读取也不展开整片。
        writer.flush()?;
    }
    writer.close()?;
    File::options().write(true).open(output)?.sync_all()?;
    Ok(())
}

pub struct Reader {
    batches: ParquetRecordBatchReader,
    batch: Option<RecordBatch>,
    row: usize,
    compact: bool,
    pending: io::Cursor<Vec<u8>>,
}
impl Reader {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_batch_size(path, 64)
    }

    pub fn open_with_batch_size(path: &Path, batch_size: usize) -> Result<Self> {
        ensure!(batch_size > 0, "列式读取批次必须大于零");
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        let schema = builder.schema();
        let codec = schema
            .metadata()
            .get("pm_archive_codec")
            .map(String::as_str);
        ensure!(
            matches!(codec, Some(VERSION | COMPACT_VERSION)),
            "未知列式归档格式"
        );
        let compact = codec == Some(COMPACT_VERSION);
        let fields = builder.schema().fields();
        ensure!(
            fields.len() >= 2
                && fields[0].data_type() == &DataType::LargeUtf8
                && fields.iter().skip(1).enumerate().all(|(i, f)| f.data_type()
                    == if compact && i % 2 == 1 {
                        &DataType::Int64
                    } else {
                        &DataType::LargeBinary
                    })
                && (!compact || fields.len() % 2 == 1),
            "列式schema损坏"
        );
        Ok(Self {
            batches: builder.with_batch_size(batch_size).build()?,
            batch: None,
            row: 0,
            compact,
            pending: io::Cursor::new(vec![]),
        })
    }
    fn advance(&mut self) -> Result<bool> {
        if self.batch.as_ref().is_none_or(|b| self.row == b.num_rows()) {
            self.batch = self.batches.next().transpose()?;
            self.row = 0;
        }
        let Some(batch) = &self.batch else {
            return Ok(false);
        };
        let templates = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .unwrap();
        let fragments: Vec<String> = serde_json::from_str(templates.value(self.row))?;
        ensure!(
            !fragments.is_empty()
                && fragments.len()
                    <= if self.compact {
                        batch.num_columns().div_ceil(2)
                    } else {
                        batch.num_columns()
                    },
            "列模板损坏"
        );
        let mut bytes = Vec::new();
        for (i, fragment) in fragments.iter().enumerate() {
            bytes.extend_from_slice(fragment.as_bytes());
            if i + 1 < fragments.len() {
                let values = batch
                    .column(1 + i * if self.compact { 2 } else { 1 })
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .unwrap();
                if self.compact {
                    let numbers = batch
                        .column(2 + i * 2)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    ensure!(
                        values.is_null(self.row) != numbers.is_null(self.row),
                        "列值缺失/重复"
                    );
                    if !numbers.is_null(self.row) {
                        bytes.extend_from_slice(numbers.value(self.row).to_string().as_bytes());
                    } else {
                        bytes.extend_from_slice(values.value(self.row));
                    }
                } else {
                    ensure!(!values.is_null(self.row), "列值缺失");
                    bytes.extend_from_slice(values.value(self.row));
                }
            }
            ensure!(bytes.len() <= MAX_LINE, "列式重建行过大");
        }
        ensure!(bytes.last() == Some(&b'\n'), "重建行不完整");
        self.pending = io::Cursor::new(bytes);
        self.row += 1;
        Ok(true)
    }
}
impl Read for Reader {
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
