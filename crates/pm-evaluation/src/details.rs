use crate::{Result, samples::*, storage};
use anyhow::{Context, ensure};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::{ArrowWriter, ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::Compression,
    file::properties::WriterProperties,
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    path::Path,
    sync::Arc,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Metadata {
    pub schema_version: u32,
    pub market: Market,
    pub settlement: Option<Settlement>,
    pub quote_watermark_ns: i64,
    pub incomplete_reasons: Vec<String>,
    pub input_digest: String,
}
fn writer(path: &Path, fields: Vec<Field>) -> Result<(ArrowWriter<File>, Arc<Schema>)> {
    let schema = Arc::new(Schema::new(fields));
    Ok((
        ArrowWriter::try_new(
            File::create_new(path)?,
            schema.clone(),
            Some(
                WriterProperties::builder()
                    .set_compression(Compression::ZSTD(Default::default()))
                    .build(),
            ),
        )?,
        schema,
    ))
}
fn field(n: &str, t: DataType, nullable: bool) -> Field {
    Field::new(n, t, nullable)
}
pub fn write_market(root: &Path, data: &MarketData) -> Result<()> {
    fs::create_dir(root)?;
    let (mut out, schema) = writer(
        &root.join("samples.parquet"),
        vec![
            field("id", DataType::Utf8, false),
            field("source_sequence", DataType::UInt64, true),
            field("timestamp_ns", DataType::Int64, false),
            field("input_timestamp_ns", DataType::Int64, false),
            field("fair", DataType::Float64, false),
            field("raw_fair", DataType::Float64, true),
            field("bid", DataType::Float64, false),
            field("ask", DataType::Float64, false),
            field("quote_timestamp_ns", DataType::Int64, false),
            field("spot_age_ns", DataType::Int64, true),
            field("book_age_ns", DataType::Int64, true),
            field("intent_count", DataType::UInt64, false),
            field("no_trade_reason", DataType::Utf8, true),
        ],
    )?;
    for samples in data.samples.chunks(8192) {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(
                samples.iter().map(|s| s.id.as_str()),
            )),
            Arc::new(UInt64Array::from_iter(
                samples.iter().map(|s| s.source_sequence),
            )),
            Arc::new(Int64Array::from_iter_values(
                samples.iter().map(|s| s.timestamp_ns),
            )),
            Arc::new(Int64Array::from_iter_values(
                samples.iter().map(|s| s.input_timestamp_ns),
            )),
            Arc::new(Float64Array::from_iter_values(
                samples.iter().map(|s| s.fair),
            )),
            Arc::new(Float64Array::from_iter(samples.iter().map(|s| s.raw_fair))),
            Arc::new(Float64Array::from_iter_values(
                samples.iter().map(|s| s.bid),
            )),
            Arc::new(Float64Array::from_iter_values(
                samples.iter().map(|s| s.ask),
            )),
            Arc::new(Int64Array::from_iter_values(
                samples.iter().map(|s| s.quote_timestamp_ns),
            )),
            Arc::new(Int64Array::from_iter(samples.iter().map(|s| s.spot_age_ns))),
            Arc::new(Int64Array::from_iter(samples.iter().map(|s| s.book_age_ns))),
            Arc::new(UInt64Array::from_iter_values(
                samples.iter().map(|s| s.submitted_intents as u64),
            )),
            Arc::new(StringArray::from_iter(
                samples.iter().map(|s| s.no_trade_reason.as_deref()),
            )),
        ];
        out.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
    }
    out.close()?;
    let (mut out, schema) = writer(
        &root.join("quotes.parquet"),
        vec![
            field("timestamp_ns", DataType::Int64, false),
            field("bid", DataType::Float64, true),
            field("ask", DataType::Float64, true),
            field("complete", DataType::Boolean, false),
        ],
    )?;
    for quotes in data.quotes.chunks(8192) {
        out.write(&RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    quotes.iter().map(|q| q.timestamp_ns),
                )),
                Arc::new(Float64Array::from_iter(quotes.iter().map(|q| q.bid))),
                Arc::new(Float64Array::from_iter(quotes.iter().map(|q| q.ask))),
                Arc::new(BooleanArray::from_iter(
                    quotes.iter().map(|q| Some(q.complete)),
                )),
            ],
        )?)?;
    }
    out.close()?;
    storage::create_json(
        &root.join("market.json"),
        &Metadata {
            schema_version: 1,
            market: data.market.clone(),
            settlement: data.settlement.clone(),
            quote_watermark_ns: data.quote_watermark_ns,
            incomplete_reasons: data.incomplete_reasons.clone(),
            input_digest: storage::fingerprint_stream(data)?,
        },
    )
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct SamplePage {
    pub input_digest: String,
    pub identity: Identity,
    pub total_rows: usize,
    pub next_offset: Option<usize>,
    pub samples: Vec<Sample>,
    pub signals: Vec<Signal>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ChartPoint {
    pub timestamp_ns: i64,
    pub fair: f64,
    pub bid: f64,
    pub ask: f64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MarketChart {
    pub identity: Identity,
    pub start_ns: i64,
    pub expiry_ns: i64,
    pub points: Vec<ChartPoint>,
}

/// 整市场绘图只读取四列，不加载逐行信号或重新计算候选条件。
pub fn market_chart(root: &Path) -> Result<MarketChart> {
    let meta: Metadata = storage::read_json(&root.join("market.json"))?;
    ensure!(meta.schema_version == 1, "未知明细 schema");
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(root.join("samples.parquet"))?)?;
    let indices = ["timestamp_ns", "fair", "bid", "ask"]
        .iter()
        .map(|name| builder.schema().index_of(name))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let projection = ProjectionMask::roots(builder.parquet_schema(), indices);
    let mut points = Vec::new();
    for batch in builder.with_projection(projection).build()? {
        let b = batch?;
        let timestamps = b
            .column_by_name("timestamp_ns")
            .context("missing timestamp_ns")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("timestamp column type")?;
        let floats = |name: &str| -> Result<&Float64Array> {
            b.column_by_name(name)
                .with_context(|| format!("missing {name}"))?
                .as_any()
                .downcast_ref()
                .context("float column type")
        };
        let fair = floats("fair")?;
        let bid = floats("bid")?;
        let ask = floats("ask")?;
        for i in 0..b.num_rows() {
            ensure!(
                !timestamps.is_null(i) && !fair.is_null(i) && !bid.is_null(i) && !ask.is_null(i),
                "绘图字段为空"
            );
            points.push(ChartPoint {
                timestamp_ns: timestamps.value(i),
                fair: fair.value(i),
                bid: bid.value(i),
                ask: ask.value(i),
            });
        }
    }
    Ok(MarketChart {
        identity: meta.market.identity,
        start_ns: meta.market.start_ns,
        expiry_ns: meta.market.expiry_ns,
        points,
    })
}

/// 按市场顺序读取现有列式契约；用于离线任务，不在网页刷新时执行。
pub fn read_market(root: &Path) -> Result<MarketData> {
    let meta: Metadata = storage::read_json(&root.join("market.json"))?;
    anyhow::ensure!(meta.schema_version == 1, "未知 market schema");
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(root.join("samples.parquet"))?)?;
    let mut samples = Vec::with_capacity(usize::try_from(
        builder.metadata().file_metadata().num_rows(),
    )?);
    // 完整读取不经过网页分页，也不生成随后丢弃的逐行评价信号。
    for batch in builder.build()? {
        append_samples(&batch?, &mut samples)?;
    }
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(File::open(root.join("quotes.parquet"))?)?
            .build()?;
    let mut quotes = vec![];
    for batch in reader {
        let b = batch?;
        let time = b
            .column_by_name("timestamp_ns")
            .context("quote time missing")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("quote time type")?;
        let bid = b
            .column_by_name("bid")
            .context("quote bid missing")?
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("quote bid type")?;
        let ask = b
            .column_by_name("ask")
            .context("quote ask missing")?
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("quote ask type")?;
        let complete = b
            .column_by_name("complete")
            .context("quote completeness missing")?
            .as_any()
            .downcast_ref::<BooleanArray>()
            .context("quote complete type")?;
        for i in 0..b.num_rows() {
            anyhow::ensure!(!time.is_null(i) && !complete.is_null(i), "报价身份为空");
            quotes.push(Quote {
                timestamp_ns: time.value(i),
                bid: (!bid.is_null(i)).then(|| bid.value(i)),
                ask: (!ask.is_null(i)).then(|| ask.value(i)),
                complete: complete.value(i),
            });
        }
    }
    let data = MarketData {
        market: meta.market,
        samples,
        quotes,
        settlement: meta.settlement,
        quote_watermark_ns: meta.quote_watermark_ns,
        incomplete_reasons: meta.incomplete_reasons,
    };
    data.validate()?;
    anyhow::ensure!(
        storage::fingerprint(&data)? == meta.input_digest,
        "列式输入内容指纹不一致"
    );
    Ok(data)
}
pub fn sample_page(root: &Path, offset: usize, limit: usize) -> Result<SamplePage> {
    ensure!(limit > 0 && limit <= 1000, "limit 必须在 1..1000");
    let meta: Metadata = storage::read_json(&root.join("market.json"))?;
    ensure!(meta.schema_version == 1, "未知明细 schema");
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(root.join("samples.parquet"))?)?;
    let total_rows = usize::try_from(builder.metadata().file_metadata().num_rows())?;
    ensure!(offset <= total_rows, "offset 超过行数");
    let mut samples = vec![];
    for batch in builder.with_offset(offset).with_limit(limit).build()? {
        append_samples(&batch?, &mut samples)?;
    }
    let next = offset + samples.len();
    Ok(SamplePage {
        input_digest: meta.input_digest,
        identity: meta.market.identity.clone(),
        total_rows,
        next_offset: (next < total_rows).then_some(next),
        signals: samples.iter().map(|s| signal(&meta.market, s)).collect(),
        samples,
    })
}

fn append_samples(batch: &RecordBatch, samples: &mut Vec<Sample>) -> Result<()> {
    let column = |name: &str| {
        batch
            .column_by_name(name)
            .with_context(|| format!("missing {name}"))
    };
    let strings = |name: &str| -> Result<&StringArray> {
        column(name)?
            .as_any()
            .downcast_ref()
            .context("string column type")
    };
    let floats = |name: &str| -> Result<&Float64Array> {
        column(name)?
            .as_any()
            .downcast_ref()
            .context("float column type")
    };
    let ints = |name: &str| -> Result<&Int64Array> {
        column(name)?
            .as_any()
            .downcast_ref()
            .context("int column type")
    };
    let ids = strings("id")?;
    let timestamps = ints("timestamp_ns")?;
    let input_timestamps = ints("input_timestamp_ns")?;
    let fair = floats("fair")?;
    let raw = floats("raw_fair")?;
    let bid = floats("bid")?;
    let ask = floats("ask")?;
    let quote_timestamps = ints("quote_timestamp_ns")?;
    let spot = ints("spot_age_ns")?;
    let book = ints("book_age_ns")?;
    let reasons = strings("no_trade_reason")?;
    let counts = column("intent_count")?
        .as_any()
        .downcast_ref::<UInt64Array>()
        .context("intent column type")?;
    let source_sequences = batch
        .column_by_name("source_sequence")
        .map(|c| {
            c.as_any()
                .downcast_ref::<UInt64Array>()
                .context("source sequence column type")
        })
        .transpose()?;
    for i in 0..batch.num_rows() {
        samples.push(Sample {
            id: ids.value(i).into(),
            source_sequence: source_sequences.and_then(|s| (!s.is_null(i)).then(|| s.value(i))),
            timestamp_ns: timestamps.value(i),
            input_timestamp_ns: input_timestamps.value(i),
            fair: fair.value(i),
            raw_fair: (!raw.is_null(i)).then(|| raw.value(i)),
            bid: bid.value(i),
            ask: ask.value(i),
            quote_timestamp_ns: quote_timestamps.value(i),
            spot_age_ns: (!spot.is_null(i)).then(|| spot.value(i)),
            book_age_ns: (!book.is_null(i)).then(|| book.value(i)),
            submitted_intents: usize::try_from(counts.value(i))?,
            no_trade_reason: (!reasons.is_null(i)).then(|| reasons.value(i).into()),
        });
    }
    Ok(())
}
