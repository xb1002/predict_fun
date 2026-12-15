use crate::{Result, ensure};
use arrow_array::{ArrayRef, Int64Array, LargeStringArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::{Compression, ZstdLevel},
    file::properties::{WriterProperties, WriterVersion},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    cmp::Ordering,
    collections::BinaryHeap,
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(super) enum Dataset {
    Gzip,
    Bbo,
}
pub(super) fn schema(dataset: Dataset) -> Arc<Schema> {
    let string = DataType::LargeUtf8;
    let mut fields = vec![
        Field::new("server_at_ms", DataType::Int64, false),
        Field::new("received_at_ms", DataType::Int64, false),
        Field::new("update_id", DataType::Int64, false),
    ];
    match dataset {
        Dataset::Bbo => {
            for name in ["bid_price", "bid_qty", "ask_price", "ask_qty"] {
                fields.push(Field::new(name, string.clone(), false));
            }
        }
        Dataset::Gzip => unreachable!(),
    }
    Arc::new(Schema::new(fields))
}
fn batch(rows: &[Value]) -> Result<RecordBatch> {
    let schema = schema(Dataset::Bbo);
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for (i, field) in schema.fields().iter().enumerate() {
        let values: Vec<_> = rows.iter().map(|r| &r[i]).collect();
        let column: ArrayRef = match field.data_type() {
            DataType::Int64 => Arc::new(Int64Array::from(
                values
                    .into_iter()
                    .map(integer)
                    .collect::<Result<Vec<_>>>()?,
            )),
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from(
                values.iter().map(|v| v.as_str()).collect::<Vec<_>>(),
            )),
            _ => unreachable!(),
        };
        arrays.push(column);
    }
    Ok(RecordBatch::try_new(schema, arrays)?)
}
fn integer(value: &Value) -> Result<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str()?.parse().ok())
        .ok_or_else(|| crate::Error::Invalid("invalid integer in spool".into()))
}
fn key(value: &Value) -> Result<(i64, i64, i64)> {
    Ok((
        integer(&value[0])?,
        integer(&value[1])?,
        integer(&value[2])?,
    ))
}
struct Entry {
    key: (i64, i64, i64),
    run: usize,
    value: Value,
}
impl Eq for Entry {}
impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        (self.key, self.run) == (other.key, other.run)
    }
}
impl Ord for Entry {
    fn cmp(&self, other: &Self) -> Ordering {
        (other.key, other.run).cmp(&(self.key, self.run))
    }
}
impl PartialOrd for Entry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
fn next(reader: &mut BufReader<File>) -> Result<Option<Value>> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        return Ok(None);
    }
    Ok(Some(serde_json::from_str(&line)?))
}
fn merge(paths: &[PathBuf], mut write: impl FnMut(Value) -> Result<()>) -> Result<()> {
    let mut readers: Vec<_> = paths
        .iter()
        .map(|p| Ok(BufReader::new(File::open(p)?)))
        .collect::<Result<_>>()?;
    let mut heap = BinaryHeap::new();
    for (run, reader) in readers.iter_mut().enumerate() {
        if let Some(value) = next(reader)? {
            heap.push(Entry {
                key: key(&value)?,
                run,
                value,
            });
        }
    }
    while let Some(entry) = heap.pop() {
        write(entry.value)?;
        if let Some(value) = next(&mut readers[entry.run])? {
            heap.push(Entry {
                key: key(&value)?,
                run: entry.run,
                value,
            });
        }
    }
    Ok(())
}
pub(super) fn write_sorted(input: &Path, output: &Path) -> Result<()> {
    let runs_dir = output.with_extension("runs");
    fs::create_dir(&runs_dir)?;
    let result: Result<()> = (|| {
        let chunk_size = 25_000;
        let batch_size = 10_000;
        let mut paths = Vec::new();
        if input.exists() {
            let mut reader = BufReader::new(File::open(input)?);
            loop {
                let mut rows = Vec::with_capacity(chunk_size);
                for _ in 0..chunk_size {
                    match next(&mut reader)? {
                        Some(value) => {
                            key(&value)?;
                            rows.push(value);
                        }
                        None => break,
                    }
                }
                if rows.is_empty() {
                    break;
                }
                rows.sort_by_key(|r| key(r).unwrap());
                let path = runs_dir.join(format!("run-{}.jsonl", paths.len()));
                let mut writer = BufWriter::new(super::storage::new_file(&path)?);
                for row in rows {
                    serde_json::to_writer(&mut writer, &row)?;
                    writer.write_all(b"\n")?;
                }
                writer.flush()?;
                paths.push(path);
            }
        }
        let mut pass = 0;
        while paths.len() > 64 {
            let mut merged = Vec::new();
            for (i, group) in paths.chunks(64).enumerate() {
                let target = runs_dir.join(format!("merge-{pass}-{i}.jsonl"));
                let mut writer = BufWriter::new(super::storage::new_file(&target)?);
                merge(group, |v| {
                    serde_json::to_writer(&mut writer, &v)?;
                    writer.write_all(b"\n")?;
                    Ok(())
                })?;
                writer.flush()?;
                merged.push(target);
            }
            for path in paths {
                fs::remove_file(path)?;
            }
            paths = merged;
            pass += 1;
        }
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_dictionary_enabled(false)
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_max_row_group_size(batch_size)
            .build();
        let mut writer = ArrowWriter::try_new(
            super::storage::new_file(output)?,
            schema(Dataset::Bbo),
            Some(props),
        )?;
        let mut rows = Vec::with_capacity(batch_size);
        merge(&paths, |value| {
            ensure(value.is_array(), "invalid spool row")?;
            rows.push(value);
            if rows.len() == batch_size {
                writer.write(&batch(&rows)?)?;
                rows.clear();
            }
            Ok(())
        })?;
        if !rows.is_empty() {
            writer.write(&batch(&rows)?)?;
        }
        writer.close()?;
        fs::OpenOptions::new()
            .write(true)
            .open(output)?
            .sync_all()?;
        Ok(())
    })();
    // 只清理本次独占创建的排序临时目录，原始 partial 保留到发布成功。
    let cleanup = fs::remove_dir_all(&runs_dir);
    result?;
    cleanup?;
    Ok(())
}
pub(super) fn same_rows(left: &Path, right: &Path) -> Result<bool> {
    let mut l = ParquetRecordBatchReaderBuilder::try_new(File::open(left)?)?
        .with_batch_size(5000)
        .build()?;
    let mut r = ParquetRecordBatchReaderBuilder::try_new(File::open(right)?)?
        .with_batch_size(5000)
        .build()?;
    loop {
        match (l.next(), r.next()) {
            (None, None) => return Ok(true),
            (Some(a), Some(b)) => {
                if a? != b? {
                    return Ok(false);
                }
            }
            _ => return Ok(false),
        }
    }
}
