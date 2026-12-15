//! 小时评价流的无损列式块。payload 保留投影契约，常用列供按需查询。
use crate::storage;
use anyhow::{Context, Result, ensure};
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::{
        ArrowWriter, ProjectionMask,
        arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelection, RowSelector},
    },
    basic::Compression,
    file::properties::WriterProperties,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    path::Path,
    sync::Arc,
};

pub fn write(path: &Path, rows: &[Value]) -> Result<()> {
    for row in rows {
        ensure!(
            timestamp(row).is_some()
                && slug(row).is_some()
                && row["run_id"].is_string()
                && row["kind"].is_string(),
            "小时记录字段不完整"
        );
    }
    let fields = vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("run_id", DataType::Utf8, false),
        Field::new("slug", DataType::Utf8, false),
        Field::new("fair", DataType::Float64, true),
        Field::new("raw_fair", DataType::Float64, true),
        Field::new("bid", DataType::Float64, true),
        Field::new("ask", DataType::Float64, true),
        Field::new("payload", DataType::Utf8, false),
    ];
    let schema = Arc::new(Schema::new(fields));
    let mut writer = ArrowWriter::try_new(
        File::create_new(path)?,
        schema.clone(),
        Some(
            WriterProperties::builder()
                .set_compression(Compression::ZSTD(Default::default()))
                .build(),
        ),
    )?;
    for rows in rows.chunks(8192) {
        let payload = rows
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<Vec<_>, _>>()?;
        let number = |pointer: &str| -> ArrayRef {
            Arc::new(Float64Array::from_iter(
                rows.iter()
                    .map(|r| r.pointer(pointer).and_then(Value::as_f64)),
            ))
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|r| timestamp(r).expect("写入前检查时间")),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r["kind"].as_str().unwrap()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r["run_id"].as_str().unwrap()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| slug(r).unwrap()),
            )),
            number("/context/pricing/up_probability"),
            number("/context/pricing/raw_up_probability"),
            number("/context/market/yes_bid"),
            number("/context/market/yes_ask"),
            Arc::new(StringArray::from_iter_values(
                payload.iter().map(String::as_str),
            )),
        ];
        writer.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
    }
    writer.close()?;
    OpenOptions::new().write(true).open(path)?.sync_all()?;
    Ok(())
}
pub fn read(path: &Path, digest: &str) -> Result<Vec<Value>> {
    let mut rows = vec![];
    visit_payloads(path, digest, |_, _, payload| {
        rows.push(serde_json::from_str(payload)?);
        Ok(())
    })?;
    Ok(rows)
}

/// 按批提供原始payload，调用方先按身份筛选，避免整小时JSON同时展开。
pub fn visit_payloads(
    path: &Path,
    digest: &str,
    mut consume: impl FnMut(&str, &str, &str) -> Result<()>,
) -> Result<()> {
    visit_ranges(path, digest, None, &mut consume)
}

/// 原文件被已验证的封存块覆盖后，仍按原快照的行范围读取；不扩大固定输入。
#[derive(Clone, Debug)]
pub struct PayloadRange {
    pub start: usize,
    pub rows: usize,
    pub logical_digest: String,
}

/// 相邻范围共享一次Parquet读取；每个原块独立校验逻辑行摘要与行数。
pub fn visit_payload_ranges(
    path: &Path,
    digest: &str,
    ranges: &[PayloadRange],
    mut consume: impl FnMut(&str, &str, &str) -> Result<()>,
) -> Result<()> {
    ensure!(!ranges.is_empty(), "小时重定向缺少行范围");
    visit_ranges(path, digest, Some(ranges), &mut consume)
}

fn visit_ranges(
    path: &Path,
    digest: &str,
    ranges: Option<&[PayloadRange]>,
    consume: &mut impl FnMut(&str, &str, &str) -> Result<()>,
) -> Result<()> {
    ensure!(storage::file_digest(path)? == digest, "小时数据摘要不匹配");
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
    let total = usize::try_from(builder.metadata().file_metadata().num_rows())?;
    let mut groups = Vec::new();
    if let Some(ranges) = ranges {
        for (i, range) in ranges.iter().enumerate() {
            let end = range
                .start
                .checked_add(range.rows)
                .context("小时行范围溢出")?;
            ensure!(range.rows > 0 && end <= total, "小时行范围越界");
            if let Some((_, previous_end, _, end_index)) = groups.last_mut()
                && *previous_end <= range.start
            {
                *previous_end = end;
                *end_index = i + 1;
            } else {
                groups.push((range.start, end, i, i + 1));
            }
        }
    } else {
        groups.push((0, total, 0, 0));
    }
    let mut first_builder = Some(builder);
    for (start, end, first, last) in groups {
        let builder = if let Some(builder) = first_builder.take() {
            builder
        } else {
            ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?
        };
        let columns = ["run_id", "slug", "payload"]
            .map(|name| builder.schema().index_of(name))
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        let projection = ProjectionMask::roots(builder.parquet_schema(), columns);
        let builder = builder.with_projection(projection).with_batch_size(1024);
        let mut expected_rows = end - start;
        let reader = if let Some(ranges) = ranges {
            let mut selectors = vec![];
            let mut cursor = 0;
            expected_rows = 0;
            for range in &ranges[first..last] {
                if range.start > cursor {
                    selectors.push(RowSelector::skip(range.start - cursor));
                }
                selectors.push(RowSelector::select(range.rows));
                cursor = range.start + range.rows;
                expected_rows += range.rows;
            }
            if cursor < total {
                selectors.push(RowSelector::skip(total - cursor));
            }
            // 非连续范围也在一次物理扫描内完成，不为每个原块从文件前缀重读。
            builder
                .with_row_selection(RowSelection::from(selectors))
                .build()?
        } else {
            builder.with_offset(start).with_limit(end - start).build()?
        };
        let mut range_index = first;
        let mut range_rows = 0;
        let mut hash = Sha256::new();
        let mut seen = 0;
        for batch in reader {
            let batch = batch?;
            let strings = |name: &str| -> Result<&StringArray> {
                batch
                    .column_by_name(name)
                    .with_context(|| format!("小时数据缺少{name}"))?
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .with_context(|| format!("小时数据{name}类型错误"))
            };
            let runs = strings("run_id")?;
            let slugs = strings("slug")?;
            let payload = strings("payload")?;
            for i in 0..payload.len() {
                ensure!(
                    !runs.is_null(i) && !slugs.is_null(i) && !payload.is_null(i),
                    "小时数据身份/payload为空"
                );
                seen += 1;
                if let Some(ranges) = ranges {
                    hash.update(payload.value(i).as_bytes());
                    hash.update(b"\n");
                    range_rows += 1;
                    if range_rows == ranges[range_index].rows {
                        ensure!(
                            format!("{:x}", hash.finalize_reset())
                                == ranges[range_index].logical_digest,
                            "小时重定向逻辑摘要不匹配"
                        );
                        range_index += 1;
                        range_rows = 0;
                    }
                }
                consume(runs.value(i), slugs.value(i), payload.value(i))?;
            }
        }
        ensure!(seen == expected_rows, "小时行范围读取不完整");
        ensure!(
            ranges.is_none() || range_index == last && range_rows == 0,
            "小时重定向行数不一致"
        );
    }
    Ok(())
}
/// 封存直接复制 Arrow 批次，避免一次把整小时 JSON 解码进内存。
pub fn merge(paths: &[(&Path, &str)], output: &Path) -> Result<()> {
    let mut writer: Option<ArrowWriter<File>> = None;
    for (path, digest) in paths {
        ensure!(storage::file_digest(path)? == *digest, "小时块摘要不匹配");
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        if writer.is_none() {
            writer = Some(ArrowWriter::try_new(
                File::create_new(output)?,
                builder.schema().clone(),
                Some(
                    WriterProperties::builder()
                        .set_compression(Compression::ZSTD(Default::default()))
                        .build(),
                ),
            )?);
        }
        for batch in builder.with_batch_size(8192).build()? {
            writer.as_mut().unwrap().write(&batch?)?;
        }
    }
    writer.context("不能封存空小时")?.close()?;
    OpenOptions::new().write(true).open(output)?.sync_all()?;
    Ok(())
}
/// 校验发布后未登记的封存文件时，流式比较行内容，不加载整小时。
pub fn content_digest(paths: &[(&Path, &str)]) -> Result<(u64, String)> {
    let mut hash = Sha256::new();
    let mut count = 0;
    for (path, digest) in paths {
        ensure!(storage::file_digest(path)? == *digest, "小时块摘要不匹配");
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?
            .with_batch_size(8192)
            .build()?;
        for batch in reader {
            let batch = batch?;
            let payload = batch
                .column_by_name("payload")
                .context("缺少payload")?
                .as_any()
                .downcast_ref::<StringArray>()
                .context("payload类型错误")?;
            for i in 0..payload.len() {
                hash.update(payload.value(i).as_bytes());
                hash.update(b"\n");
                count += 1;
            }
        }
    }
    Ok((count, format!("{:x}", hash.finalize())))
}
pub fn timestamp(row: &Value) -> Option<i64> {
    row["evaluation_started_ns"]
        .as_i64()
        .or_else(|| {
            row.pointer("/context/execution/timestamp_ns")
                .and_then(Value::as_i64)
        })
        .or_else(|| row["timestamp_ns"].as_i64())
}
pub fn slug(row: &Value) -> Option<&str> {
    row.pointer("/context/market/market_id")
        .and_then(Value::as_str)
        .or_else(|| row.pointer("/context/market_id").and_then(Value::as_str))
        .or_else(|| row["market_id"].as_str())
}
