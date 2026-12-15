use anyhow::{Context, Result};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{BufReader, BufWriter, Read, Write},
    path::Path,
};

const JSON_BUFFER_BYTES: usize = 64 * 1024;

struct DigestWriter(Sha256);

impl Write for DigestWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// 与 `fingerprint` 的 JSON/SHA256 身份相同，但不驻留完整 JSON 编码。
pub fn fingerprint_stream(value: &impl Serialize) -> Result<String> {
    let mut writer = BufWriter::with_capacity(JSON_BUFFER_BYTES, DigestWriter(Sha256::new()));
    serde_json::to_writer(&mut writer, value)?;
    writer.flush()?;
    Ok(format!("{:x}", writer.get_ref().0.clone().finalize()))
}

struct DigestReader<R> {
    reader: R,
    digest: Sha256,
}

impl<R: Read> Read for DigestReader<R> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let count = self.reader.read(bytes)?;
        self.digest.update(&bytes[..count]);
        Ok(count)
    }
}

/// 单次读取同时解析并校验不可变 JSON；摘要包含文件中所有原始字节。
pub fn read_json_verified<T: DeserializeOwned>(path: &Path, expected_digest: &str) -> Result<T> {
    let mut input = DigestReader {
        reader: File::open(path)?,
        digest: Sha256::new(),
    };
    let value = serde_json::from_reader(BufReader::with_capacity(JSON_BUFFER_BYTES, &mut input))
        .with_context(|| format!("读取 {}", path.display()))?;
    anyhow::ensure!(
        format!("{:x}", input.digest.finalize()) == expected_digest,
        "JSON 内容摘要不一致: {}",
        path.display()
    );
    Ok(value)
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    serde_json::from_reader(BufReader::with_capacity(
        JSON_BUFFER_BYTES,
        File::open(path)?,
    ))
    .with_context(|| format!("读取 {}", path.display()))
}
pub fn create_json(path: &Path, value: &impl Serialize) -> Result<()> {
    anyhow::ensure!(!path.exists(), "结果已存在，拒绝覆盖 {}", path.display());
    let pending = path.with_extension(format!(
        "pending-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    ));
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&pending)?;
    let mut writer = BufWriter::with_capacity(JSON_BUFFER_BYTES, file);
    serde_json::to_writer(&mut writer, value)?;
    writer.write_all(b"\n")?;
    // 先将用户态缓冲写入文件，再 fsync，保持原有落盘后原子发布顺序。
    writer.flush()?;
    writer.get_ref().sync_all()?;
    drop(writer);
    std::fs::rename(&pending, path)?;
    Ok(())
}
pub fn fingerprint(value: &impl Serialize) -> Result<String> {
    Ok(fingerprint_json(&serde_json::to_vec(value)?))
}

/// 与 fingerprint 使用完全相同的 JSON 编码，供已有二进制摘要索引直接落盘。
pub fn binary_fingerprint(value: &impl Serialize) -> Result<[u8; 32]> {
    Ok(binary_fingerprint_json(&serde_json::to_vec(value)?))
}

/// 仅供已有 serde_json 编码内容复用身份；不重编码、不规范化或校验 JSON。
pub fn fingerprint_json(encoded_json: &[u8]) -> String {
    format!("{:x}", Sha256::digest(encoded_json))
}

/// 与 binary_fingerprint 相同的 SHA256 身份，输入必须是调用方已编码的 JSON。
pub fn binary_fingerprint_json(encoded_json: &[u8]) -> [u8; 32] {
    Sha256::digest(encoded_json).into()
}
pub fn file_digest(path: &Path) -> Result<String> {
    let mut f = File::open(path)?;
    let mut hash = Sha256::new();
    let mut bytes = [0; 65536];
    loop {
        let n = f.read(&mut bytes)?;
        if n == 0 {
            break;
        }
        hash.update(&bytes[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

/// 小型派生结构复用现有Parquet/ZSTD依赖，避免稀疏统计JSON占用大量磁盘。
pub fn create_columnar_json(path: &Path, value: &impl Serialize) -> Result<()> {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
    use std::sync::Arc;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8,
        false,
    )]));
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    let mut writer = ArrowWriter::try_new(
        file,
        schema.clone(),
        Some(
            WriterProperties::builder()
                .set_compression(Compression::ZSTD(Default::default()))
                .build(),
        ),
    )?;
    writer.write(&RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![serde_json::to_string(
            value,
        )?]))],
    )?)?;
    writer.close()?;
    OpenOptions::new().write(true).open(path)?.sync_all()?;
    Ok(())
}

pub fn read_columnar_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    use arrow_array::{Array, StringArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let batch = reader.next().context("空摘要文件")??;
    anyhow::ensure!(
        batch.num_rows() == 1 && reader.next().is_none(),
        "摘要文件行数错误"
    );
    let payload = batch
        .column_by_name("payload")
        .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        .context("摘要格式错误")?;
    anyhow::ensure!(!payload.is_null(0), "空摘要内容");
    Ok(serde_json::from_str(payload.value(0))?)
}

/// 把摘要压缩成一个 Parquet/ZSTD blob，便于与消费进度一起写入 SQLite 事务。
pub fn encode_columnar_json(value: &impl Serialize) -> Result<Vec<u8>> {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
    use std::sync::Arc;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8,
        false,
    )]));
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(
        &mut bytes,
        schema.clone(),
        Some(
            WriterProperties::builder()
                .set_compression(Compression::ZSTD(Default::default()))
                .build(),
        ),
    )?;
    writer.write(&RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![serde_json::to_string(
            value,
        )?]))],
    )?)?;
    writer.close()?;
    Ok(bytes)
}

/// 直接从 SQLite blob 解码；不建立临时文件，也不引入额外压缩依赖。
pub fn decode_columnar_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    use arrow_array::{Array, StringArray};
    use parquet::{
        DecodeResult, arrow::push_decoder::ParquetPushDecoderBuilder,
        file::metadata::ParquetMetaDataPushDecoder,
    };
    let length = bytes.len() as u64;
    let mut metadata = ParquetMetaDataPushDecoder::try_new(length)?;
    metadata.push_range(0..length, bytes.to_vec().into())?;
    let DecodeResult::Data(metadata) = metadata.try_decode()? else {
        anyhow::bail!("摘要元数据不完整");
    };
    let mut reader =
        ParquetPushDecoderBuilder::try_new_decoder(std::sync::Arc::new(metadata))?.build()?;
    reader.push_range(0..length, bytes.to_vec().into())?;
    let DecodeResult::Data(batch) = reader.try_decode()? else {
        anyhow::bail!("摘要内容不完整");
    };
    anyhow::ensure!(
        batch.num_rows() == 1 && matches!(reader.try_decode()?, DecodeResult::Finished),
        "摘要文件行数错误"
    );
    let payload = batch
        .column_by_name("payload")
        .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        .context("摘要格式错误")?;
    anyhow::ensure!(!payload.is_null(0), "空摘要内容");
    Ok(serde_json::from_str(payload.value(0))?)
}
