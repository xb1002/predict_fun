use anyhow::{Context, Result, ensure};
use pm_contracts::Validate;
use pm_evaluation::{samples::*, storage};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Cursor {
    pub offset: u64,
    pub prefix_sha256: String,
    pub records: u64,
    #[serde(default)]
    pub checkpoint: Option<pm_archive::input::PrefixCheckpoint>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MarketEntry {
    pub market: Market,
    pub journal: String,
    pub revision: u64,
    pub quote_records_enabled: bool,
    #[serde(default)]
    pub settlement: Option<Settlement>,
    #[serde(default)]
    pub settlement_indexed: bool,
    #[serde(default)]
    pub last_quote_bucket: Option<i64>,
    #[serde(default)]
    pub quote_interval_ms: Option<u64>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct State {
    pub schema_version: u32,
    #[serde(default)]
    pub projection_version: u32,
    pub generation: u64,
    pub sources: BTreeMap<String, Cursor>,
    pub sequences: BTreeMap<String, u64>,
    pub runs: BTreeMap<String, Value>,
    pub markets: BTreeMap<String, MarketEntry>,
    pub last_timestamp_ns: Option<i64>,
    pub records: u64,
    #[serde(default)]
    pub committed_settlements: BTreeSet<String>,
    #[serde(default)]
    pub settlement_poll: BTreeMap<String, Value>,
}
pub struct Store {
    pub root: PathBuf,
    pub state: State,
    _lock: Option<File>,
    pub prefix_validation_bytes: u64,
}
#[derive(Serialize, Deserialize)]
struct JournalRow {
    id: String,
    record: Value,
}
fn prefix_hasher(input: &mut dyn Read, offset: u64) -> Result<Sha256> {
    let mut reader = input.take(offset);
    let mut h = Sha256::new();
    let mut buffer = [0; 65536];
    let mut size = 0;
    loop {
        let n = reader.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        size += n as u64;
        h.update(&buffer[..n]);
    }
    ensure!(size == offset, "源文件被截断");
    Ok(h)
}
impl Store {
    pub fn open(root: &Path) -> Result<Self> {
        fs::create_dir_all(root)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join("writer.lock"))?;
        lock.try_lock()
            .context("评价目录已经被另一个写入进程使用")?;
        fs::create_dir_all(root.join("markets"))?;
        fs::create_dir_all(root.join("state"))?;
        fs::create_dir_all(root.join("results"))?;
        let mut paths = fs::read_dir(root.join("state"))?
            .map(|e| e.map(|e| e.path()))
            .collect::<std::io::Result<Vec<_>>>()?;
        paths.retain(|p| p.extension().is_some_and(|e| e == "json"));
        paths.sort();
        let state = match paths.last() {
            Some(p) => storage::read_json::<State>(p)?,
            None => State {
                schema_version: 1,
                projection_version: 1,
                ..Default::default()
            },
        };
        ensure!(state.schema_version == 1, "未知恢复 schema");
        Ok(Self {
            root: root.into(),
            state,
            _lock: Some(lock),
            prefix_validation_bytes: 0,
        })
    }
    pub fn read(root: &Path) -> Result<Self> {
        let mut paths = fs::read_dir(root.join("state"))?
            .map(|e| e.map(|e| e.path()))
            .collect::<std::io::Result<Vec<_>>>()?;
        paths.retain(|p| p.extension().is_some_and(|e| e == "json"));
        paths.sort();
        let state = storage::read_json::<State>(paths.last().context("没有已提交状态")?)?;
        ensure!(state.schema_version == 1, "未知恢复 schema");
        Ok(Self {
            root: root.into(),
            state,
            _lock: None,
            prefix_validation_bytes: 0,
        })
    }
    pub fn read_generation(root: &Path, generation: u64) -> Result<Self> {
        let state: State = storage::read_json(&root.join(format!("state/{generation:020}.json")))?;
        ensure!(
            state.schema_version == 1 && state.generation == generation,
            "恢复版本不匹配"
        );
        Ok(Self {
            root: root.into(),
            state,
            _lock: None,
            prefix_validation_bytes: 0,
        })
    }
    pub fn save_settlement_poll(&mut self, key: &str, status: Value) -> Result<()> {
        ensure!(self._lock.is_some(), "只读 Store 不能更新结算进度");
        let before = self.state.clone();
        self.state.settlement_poll.insert(key.into(), status);
        self.state.generation += 1;
        let result = storage::create_json(
            &self
                .root
                .join(format!("state/{:020}.json", self.state.generation)),
            &self.state,
        );
        if result.is_err() {
            self.state = before;
        }
        result
    }
    fn open_journal(&self, journal: &str) -> Result<pm_archive::stream::SegmentedWriter> {
        let path = self.root.join(journal);
        // 评价是后台任务。归档器可能短暂持有分片恢复锁，等待其完成后再读清单，
        // 不把正常的归档交接误报成“已有评价进程”，也不影响策略写入的锁策略。
        pm_archive::stream::SegmentedWriter::resume_with_timeout(
            &path,
            8 * 1024 * 1024,
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(30),
        )
        .with_context(|| format!("打开评价分片失败: {}", path.display()))
    }
    fn write_journal(file: &mut impl Write, id: &str, record: &Value) -> Result<()> {
        #[derive(Serialize)]
        struct Row<'a> {
            id: &'a str,
            record: &'a Value,
        }
        serde_json::to_writer(&mut *file, &Row { id, record })?;
        file.write_all(b"\n")?;
        Ok(())
    }
    fn append(&self, journal: &str, id: &str, record: &Value) -> Result<()> {
        let mut writer = self.open_journal(journal)?;
        Self::write_journal(&mut writer, id, record)?;
        writer.sync_all()?;
        if writer.rotation_due(0) {
            writer.rotate()?;
        }
        Ok(())
    }
    fn market_key(run: &str, slug: &str) -> String {
        format!("{run}:{slug}")
    }
    fn ensure_market(&mut self, run: &str, context: &Value) -> Result<String> {
        let slug = context["market_id"].as_str().context("market_id missing")?;
        let key = Self::market_key(run, slug);
        if self.state.markets.contains_key(&key) {
            return Ok(key);
        }
        let metadata = self
            .state
            .runs
            .get(run)
            .context("decision 前缺少 run_metadata")?;
        let market = market_from_context(run, metadata, context)?;
        let journal = format!("markets/{}.jsonl", storage::fingerprint(&key)?);
        self.state.markets.insert(
            key.clone(),
            MarketEntry {
                market,
                journal,
                revision: 0,
                quote_records_enabled: metadata["evaluation_recording_enabled"]
                    .as_bool()
                    .unwrap_or(false),
                settlement: None,
                settlement_indexed: true,
                last_quote_bucket: None,
                quote_interval_ms: None,
            },
        );
        Ok(key)
    }
    pub fn poll(&mut self, source: &Path, max_records: usize) -> Result<usize> {
        self.poll_bounded(source, max_records, None)
    }
    /// 固定只追加日志的字节边界，单次流式导入；尾部半行留给下次刷新。
    pub fn poll_to(&mut self, source: &Path, boundary: u64) -> Result<usize> {
        ensure!(
            pm_archive::input::logical_len(source)? >= boundary,
            "实盘源在读取期间被截断"
        );
        self.poll_bounded(source, usize::MAX, Some(boundary))
    }
    fn poll_bounded(
        &mut self,
        source: &Path,
        max_records: usize,
        boundary: Option<u64>,
    ) -> Result<usize> {
        ensure!(self._lock.is_some(), "只读 Store 不能推进输入");
        ensure!(max_records > 0, "max_records 必须大于零");
        let input = pm_archive::input::open(source)?;
        let source_name = input.identity.clone();
        let source_id = storage::fingerprint(&source_name)?;
        let old = self
            .state
            .sources
            .get(&source_name)
            .cloned()
            .unwrap_or_default();
        let mut input =
            pm_archive::input::IncrementalInput::open(source, old.offset, old.checkpoint.as_ref())?;
        if let Some(boundary) = boundary {
            ensure!(boundary >= old.offset, "实盘边界早于已提交游标");
        }
        let remaining = boundary.map_or(u64::MAX, |b| b - input.prefix_start);
        let mut bounded =
            std::mem::replace(&mut input.reader, Box::new(std::io::empty())).take(remaining);
        let prefix_bytes = old.offset - input.prefix_start;
        let mut hasher = prefix_hasher(&mut bounded, prefix_bytes)?;
        self.prefix_validation_bytes = prefix_bytes + input.revalidated_bytes;
        if old.offset > 0 {
            ensure!(
                format!("{:x}", hasher.clone().finalize()) == old.prefix_sha256,
                "源文件已替换或历史内容改变"
            );
        }
        let mut reader = BufReader::new(bounded);
        let before = self.state.clone();
        let mut offset = old.offset;
        let mut accepted = 0;
        let mut writers: BTreeMap<String, BufWriter<pm_archive::stream::SegmentedWriter>> =
            BTreeMap::new();
        let processing = (|| -> Result<()> {
            while accepted < max_records {
                let mut bytes = vec![];
                let n = reader.read_until(b'\n', &mut bytes)?;
                if n == 0 || bytes.last() != Some(&b'\n') {
                    break;
                }
                let mut record: Value =
                    serde_json::from_slice(&bytes).context("损坏的完整 JSONL 记录")?;
                if record["kind"] == "fill_fact" {
                    let fact: pm_contracts::auxiliary::FillFact =
                        serde_json::from_value(record["data"].clone())?;
                    fact.validate()?;
                    record["market_id"] = fact.identity.key().into();
                }
                let definition =
                    if record["kind"] == "evaluation_market" && !record["definition"].is_null() {
                        Some(serde_json::from_value(record["definition"].clone())?)
                    } else {
                        let native = record_market_id(&record);
                        self.state.markets.values().find_map(|entry| {
                            let definition = entry.market.definition.as_ref()?;
                            (record["run_id"].as_str() == Some(&entry.market.identity.run_id)
                                && native.is_some_and(|id| {
                                    id == definition.identity.native_market_id
                                        || id == definition.identity.key()
                                }))
                            .then(|| definition.clone())
                        })
                    };
                if let Some(definition) = definition {
                    normalize_market_record(&mut record, &definition)?;
                }
                hasher.update(&bytes);
                let id = format!("{source_id}:{offset}");
                offset += n as u64;
                if record["kind"] == "control_applied" {
                    if let Some(applied) =
                        pm_contracts::monitoring::AppliedSettings::from_record(&record)
                    {
                        record
                            .as_object_mut()
                            .context("控制记录非对象")?
                            .extend(serde_json::to_value(applied)?.as_object().unwrap().clone());
                    }
                }
                let kind = record["kind"].as_str().context("record kind missing")?;
                if kind == "run_metadata" && record["evaluation_recording_enabled"] == true {
                    ensure!(
                        matches!(
                            record["quote_sampling"]["interval_ms"].as_u64(),
                            Some(10 | 50 | 100)
                        ) && record["quote_sampling"]["format"] == "evaluation_quote_v1",
                        "旧逐 tick 评价源不能导入监控，请选择 10ms/50ms/100ms 采样的新运行或转换后的历史数据"
                    );
                }
                if kind == "evaluation_event" {
                    let event: pm_contracts::CanonicalEvent =
                        serde_json::from_value(record["event"].clone())?;
                    ensure!(
                        matches!(event, pm_contracts::CanonicalEvent::MarketResolved(_)),
                        "禁止向监控评价缓存导入逐 tick 盘口事件"
                    );
                }
                let run = match record["run_id"].as_str() {
                    Some(run) => run,
                    None if record["audit_sequence"].is_null() => "unattributed_diagnostic",
                    None => anyhow::bail!("关键记录缺少 run_id"),
                };
                if let Some(sequence) = record["audit_sequence"].as_u64() {
                    let previous = self
                        .state
                        .sequences
                        .entry(format!("{source_name}:{run}"))
                        .or_default();
                    ensure!(
                        sequence == *previous + 1,
                        "关键序号缺口/重复: expected {}, got {}",
                        *previous + 1,
                        sequence
                    );
                    *previous = sequence;
                }
                if kind == "run_metadata"
                    && (record["evaluation_stream"] != true || !self.state.runs.contains_key(run))
                {
                    self.state.runs.insert(run.into(), record.clone());
                }
                if kind == "control_applied" && record["evaluation_stream"] != true {
                    let metadata = self
                        .state
                        .runs
                        .get_mut(run)
                        .context("控制更新先于运行元数据")?;
                    if metadata.get("parameter_history").is_none() {
                        metadata["parameter_history"] = json!([]);
                    }
                    metadata["parameter_history"]
                        .as_array_mut()
                        .context("parameter_history 非数组")?
                        .push(record.clone());
                    for entry in self
                        .state
                        .markets
                        .values_mut()
                        .filter(|m| m.market.identity.run_id == run)
                    {
                        entry.revision += 1;
                    }
                }
                if kind == "run_stopped" {
                    let metadata = self
                        .state
                        .runs
                        .get_mut(run)
                        .context("停机记录先于运行元数据")?;
                    metadata["stopped_ns"] = record["timestamp_ns"].clone();
                    metadata["stop_cancel_open_orders"] = record["cancel_open_orders"].clone();
                }
                if kind == "trading_initial_position" && record["evaluation_stream"] != true {
                    let metadata = self
                        .state
                        .runs
                        .get_mut(run)
                        .context("初始库存先于运行元数据")?;
                    let slug = record["market_id"].as_str().context("初始库存缺少市场")?;
                    if metadata["initial_positions"].is_null() {
                        metadata["initial_positions"] = json!({});
                    }
                    metadata["initial_positions"][slug] = record["position"].clone();
                }
                let key = match kind {
                    "evaluation_market" => Some(self.ensure_market(run, &record["context"])?),
                    "decision" | "order_signal" => {
                        Some(self.ensure_market(run, &record["context"]["market"])?)
                    }
                    "evaluation_event" | "evaluation_quote" => record["market_id"]
                        .as_str()
                        .map(|s| Self::market_key(run, s)),
                    "evaluation_settlement" => record["market_id"]
                        .as_str()
                        .map(|s| Self::market_key(run, s)),
                    "order_dispatch"
                    | "order_state"
                    | "fill_fact"
                    | "cancel_requested"
                    | "signal_gate"
                    | "markout"
                    | "risk_state"
                    | "evaluation_quote_gap" => record["market_id"]
                        .as_str()
                        .map(|s| Self::market_key(run, s)),
                    _ => None,
                };
                let journal = if let Some(key) = key {
                    if kind == "evaluation_quote" {
                        let interval =
                            record["interval_ms"].as_u64().context("缺少报价采样间隔")?;
                        ensure!(
                            matches!(interval, 10 | 50 | 100),
                            "评价报价采样仅支持 10ms/50ms/100ms"
                        );
                        let timestamp = record["timestamp_ns"].as_i64().context("缺少报价时间")?;
                        let bucket = timestamp.div_euclid(interval as i64 * 1_000_000);
                        let entry = self
                            .state
                            .markets
                            .get_mut(&key)
                            .context("报价先于市场定义")?;
                        ensure!(
                            entry.quote_interval_ms.is_none_or(|i| i == interval),
                            "同市场报价采样间隔改变"
                        );
                        ensure!(
                            entry.last_quote_bucket.is_none_or(|b| bucket > b),
                            "报价重复时间桶或逆序，拒绝逐 tick 评价源"
                        );
                        entry.quote_interval_ms = Some(interval);
                        entry.last_quote_bucket = Some(bucket);
                    }
                    if kind == "evaluation_settlement" {
                        update_settlement(
                            &mut self
                                .state
                                .markets
                                .get_mut(&key)
                                .context("结算先于市场定义")?
                                .settlement,
                            serde_json::from_value(record["settlement"].clone())?,
                        )?;
                    }
                    let entry = self.state.markets.get(&key).context("事件先于市场定义")?;
                    let journal = entry.journal.clone();
                    self.state.markets.get_mut(&key).unwrap().revision += 1;
                    journal
                } else {
                    "runtime.jsonl".into()
                };
                let projected = if self.state.projection_version == 1 {
                    project_record(&record)
                } else {
                    Some(record.clone())
                };
                if let Some(record) = projected {
                    if !writers.contains_key(&journal) {
                        writers.insert(
                            journal.clone(),
                            BufWriter::new(self.open_journal(&journal)?),
                        );
                    }
                    Self::write_journal(writers.get_mut(&journal).unwrap(), &id, &record)?;
                    let writer = writers.get_mut(&journal).unwrap();
                    if writer.get_ref().rotation_due(writer.buffer().len()) {
                        writer.flush()?;
                        writer.get_mut().rotate()?;
                    }
                }
                if let Some(timestamp) = record["timestamp_ns"].as_i64().or_else(|| {
                    record
                        .pointer("/context/execution/timestamp_ns")
                        .and_then(Value::as_i64)
                }) {
                    self.state.last_timestamp_ns = Some(
                        self.state
                            .last_timestamp_ns
                            .map_or(timestamp, |t| t.max(timestamp)),
                    );
                }
                accepted += 1;
            }
            for writer in writers.values_mut() {
                writer.flush()?;
                writer.get_ref().sync_all()?;
            }
            if accepted > 0 {
                drop(reader);
                let (checkpoint, prefix_sha256) = match input.checkpoint(offset)? {
                    Some((checkpoint, hash)) => (Some(checkpoint), hash),
                    None => (None, format!("{:x}", hasher.finalize())),
                };
                self.state.sources.insert(
                    source_name.clone(),
                    Cursor {
                        offset,
                        prefix_sha256,
                        records: old.records + accepted as u64,
                        checkpoint,
                    },
                );
                self.state.records += accepted as u64;
                self.state.generation += 1;
                storage::create_json(
                    &self
                        .root
                        .join(format!("state/{:020}.json", self.state.generation)),
                    &self.state,
                )?;
            }
            Ok(())
        })();
        if let Err(e) = processing {
            self.state = before;
            return Err(e);
        }
        pm_archive::maintenance::acknowledge_input(
            source,
            offset,
            &format!(
                "pm-live-evaluation:{}",
                storage::fingerprint(&self.root.canonicalize()?)?
            ),
        )?;
        Ok(accepted)
    }
    pub fn journal(&self, entry: &MarketEntry) -> Result<Vec<Value>> {
        self.journal_filtered(entry, |_| true)
    }
    pub fn execution_journal(&self, entry: &MarketEntry) -> Result<Vec<Value>> {
        self.journal_filtered(entry, |record| {
            matches!(
                record["kind"].as_str(),
                Some(
                    "order_signal"
                        | "signal_gate"
                        | "markout"
                        | "order_state"
                        | "fill_fact"
                        | "account_baseline"
                        | "inventory_adjustment"
                        | "order_dispatch"
                        | "cancel_requested"
                )
            )
        })
    }
    pub fn account_journal(&self, entry: &MarketEntry) -> Result<Vec<Value>> {
        let mut global = entry.clone();
        global.journal = "runtime.jsonl".into();
        self.journal_filtered(&global, |r| {
            r["run_id"] == entry.market.identity.run_id
                && matches!(
                    r["kind"].as_str(),
                    Some("account_baseline" | "inventory_adjustment")
                )
        })
    }
    fn journal_filtered(
        &self,
        entry: &MarketEntry,
        include: impl Fn(&Value) -> bool,
    ) -> Result<Vec<Value>> {
        let mut unique = BTreeMap::new();
        let committed = self
            .state
            .sources
            .iter()
            .map(|(p, c)| Ok((storage::fingerprint(p)?, c.offset)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let path = self.root.join(&entry.journal);
        if !pm_archive::input::exists(&path) {
            return Ok(vec![]);
        }
        let mut reader = BufReader::new(pm_archive::input::open(&path)?.reader);
        loop {
            let mut line = vec![];
            if reader.read_until(b'\n', &mut line)? == 0 || line.last() != Some(&b'\n') {
                break;
            }
            let row: JournalRow = serde_json::from_slice(&line)?;
            if row.id.starts_with("settlement:") {
                if !self.state.committed_settlements.contains(&row.id) {
                    continue;
                }
            } else {
                let (source, offset) = row.id.split_once(':').context("归档 source id 错误")?;
                let offset = offset.parse::<u64>()?;
                if !committed.get(source).is_some_and(|&end| offset < end) {
                    continue;
                }
            }
            if !include(&row.record) {
                continue;
            }
            match unique.entry(row.id) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(row.record);
                }
                std::collections::btree_map::Entry::Occupied(entry) => {
                    ensure!(*entry.get() == row.record, "归档身份冲突");
                }
            }
        }
        // 恢复重复追加保持原本顺序，由业务时间/序号排序而非源路径哈希。
        let mut rows = unique
            .into_iter()
            .map(|(id, mut value)| {
                value["_source_record_id"] = Value::String(id);
                value
            })
            .collect::<Vec<_>>();
        rows.sort_by_key(|r| {
            if let Some(sequence) = r["audit_sequence"].as_u64() {
                return (0, i128::from(sequence));
            }
            let time = r["timestamp_ns"]
                .as_i64()
                .or_else(|| {
                    r.pointer("/context/execution/timestamp_ns")
                        .and_then(Value::as_i64)
                })
                .or_else(|| {
                    r.pointer("/settlement/confirmed_at_ns")
                        .and_then(Value::as_i64)
                });
            (1, i128::from(time.unwrap_or(0)))
        });
        if self._lock.is_some() {
            pm_archive::maintenance::acknowledge_input(
                &path,
                u64::MAX,
                &format!(
                    "pm-live-evaluation-journal:{}",
                    storage::fingerprint(&self.root.canonicalize()?)?
                ),
            )?;
        }
        Ok(rows)
    }
    pub fn runtime_records(&self) -> Result<Vec<Value>> {
        let entry = MarketEntry {
            market: self
                .state
                .markets
                .values()
                .next()
                .context("没有市场定义")?
                .market
                .clone(),
            journal: "runtime.jsonl".into(),
            revision: 0,
            quote_records_enabled: false,
            settlement: None,
            settlement_indexed: false,
            last_quote_bucket: None,
            quote_interval_ms: None,
        };
        self.journal(&entry)
    }
    pub fn record_settlement(&mut self, key: &str, settlement: &Settlement) -> Result<()> {
        ensure!(self._lock.is_some(), "只读 Store 不能写结算");
        let entry = self
            .state
            .markets
            .get(key)
            .context("unknown settlement market")?;
        let mut existing = if entry.settlement_indexed {
            entry.settlement.clone()
        } else {
            decode_pricing_market(self, entry)?.settlement
        };
        let previous = existing.clone();
        update_settlement(&mut existing, settlement.clone())?;
        if existing == previous {
            return Ok(());
        }
        let id = format!("settlement:{}:{}", key, settlement.revision);
        let before = self.state.clone();
        self.append(&entry.journal,&id,&json!({"kind":"evaluation_settlement","run_id":entry.market.identity.run_id,"market_id":entry.market.identity.slug,"settlement":settlement}))?;
        self.state.markets.get_mut(key).unwrap().revision += 1;
        self.state.markets.get_mut(key).unwrap().settlement = existing;
        self.state.markets.get_mut(key).unwrap().settlement_indexed = true;
        self.state.committed_settlements.insert(id);
        self.state.generation += 1;
        let result = storage::create_json(
            &self
                .root
                .join(format!("state/{:020}.json", self.state.generation)),
            &self.state,
        );
        if result.is_err() {
            self.state = before;
        }
        result
    }
}

/// 小型评价投影：审计校验与市场索引已经在原始记录边界完成。
/// 完整上下文仍保存在源归档，投影不能用于替代交易审计源。
pub fn project_record(record: &Value) -> Option<Value> {
    let kind = record["kind"].as_str()?;
    match kind {
        "decision" => {
            let mut row = record.clone();
            let context = &record["context"];
            let take = |value: &Value, keys: &[&str]| -> Value {
                let mut object = serde_json::Map::new();
                for key in keys {
                    if let Some(value) = value.get(*key) {
                        object.insert((*key).into(), value.clone());
                    }
                }
                Value::Object(object)
            };
            row["context"] = json!({
                "market":take(&context["market"], &["market_id","timestamp_ns","yes_bid","yes_ask",
                    "book_timestamp_ns","book_timestamp_ns","spot_age_ns","book_age_ns","book_age_ns"]),
                "pricing":take(&context["pricing"], &["up_probability","raw_up_probability","base_up_probability"]),
                "execution":take(&context["execution"], &["timestamp_ns"])
            });
            if let Some(object) = row.as_object_mut() {
                object.remove("recorded_at_ns");
                object.remove("decision_completed_ns");
            }
            Some(row)
        }
        "metrics_window" | "metrics_cumulative" | "metrics_final" => {
            let mut row = record.clone();
            let object = row.as_object_mut().unwrap();
            // interval是可合并完整直方图的唯一评价来源；顶层重复窗口不再复制。
            for key in ["runtime", "bridge_metrics", "markets"] {
                object.remove(key);
            }
            Some(row)
        }
        "run_metadata"
        | "run_stopped"
        | "trading_initial_position"
        | "control_applied"
        | "evaluation_market"
        | "evaluation_quote"
        | "evaluation_quote_gap"
        | "evaluation_event"
        | "evaluation_settlement"
        | "market_final"
        | "order_signal"
        | "order_state"
        | "fill_fact"
        | "account_baseline"
        | "inventory_adjustment"
        | "order_dispatch"
        | "cancel_requested"
        | "signal_gate"
        | "markout"
        | "risk_state" => Some(record.clone()),
        _ => None,
    }
}

pub fn decode_market_versions(store: &Store, entry: &MarketEntry) -> Result<Vec<MarketData>> {
    let metadata = &store.state.runs[&entry.market.identity.run_id];
    decode_versions(metadata, decode_pricing_market(store, entry)?)
}

/// 已验证的录制行也可来自固定小时清单，不重新读取市场历史日志。
pub fn decode_recorded_rows(
    metadata: &Value,
    entry: &MarketEntry,
    rows: Vec<Value>,
) -> Result<Vec<MarketData>> {
    decode_versions(
        metadata,
        decode_rows(metadata, entry, rows.into_iter().map(Ok), usize::MAX)?,
    )
}
/// 小时输入逐行解码；消费者完成一个参数版本后即可释放其数据。
pub fn visit_recorded_rows(
    metadata: &Value,
    entry: &MarketEntry,
    rows: impl IntoIterator<Item = Result<Value>>,
    max_heap_bytes: usize,
    consume: impl FnMut(MarketData) -> Result<()>,
) -> Result<()> {
    visit_versions(
        metadata,
        decode_rows(metadata, entry, rows, max_heap_bytes)?,
        consume,
    )
}

/// 定价与录制 Fair 只解码事实，不解释运行策略或按参数版本复制样本。
pub fn visit_pricing_rows(
    metadata: &Value,
    entry: &MarketEntry,
    rows: impl IntoIterator<Item = Result<Value>>,
    max_heap_bytes: usize,
    mut consume: impl FnMut(MarketData) -> Result<()>,
) -> Result<()> {
    consume(decode_rows(metadata, entry, rows, max_heap_bytes)?)
}

fn decode_versions(metadata: &Value, base: MarketData) -> Result<Vec<MarketData>> {
    let mut result = Vec::new();
    visit_versions(metadata, base, |data| {
        result.push(data);
        Ok(())
    })?;
    Ok(result)
}

fn visit_versions(
    metadata: &Value,
    mut base: MarketData,
    mut consume: impl FnMut(MarketData) -> Result<()>,
) -> Result<()> {
    base.market.strategy = recorded_strategy(metadata)?;
    let Some(history) = metadata["parameter_history"]
        .as_array()
        .filter(|h| !h.is_empty())
    else {
        return consume(base);
    };
    let mut intervals: BTreeMap<String, (StrategySpec, Vec<Window>)> = BTreeMap::new();
    let mut updates = vec![(
        i64::MIN,
        metadata["strategy"].clone(),
        metadata["strategy_name"].clone(),
    )];
    for row in history {
        updates.push((
            row["timestamp_ns"].as_i64().context("控制生效时间缺失")?,
            row["strategy"].clone(),
            row["strategy_name"].clone(),
        ));
    }
    ensure!(
        updates.windows(2).all(|w| w[0].0 <= w[1].0),
        "参数更新时间倒退"
    );
    for (i, (start, config, name)) in updates.iter().enumerate() {
        let end = updates.get(i + 1).map_or(i64::MAX, |u| u.0);
        if *start == end {
            continue;
        }
        let mut config = config.clone();
        let version = storage::fingerprint(&config)?;
        config["name"] = name.clone();
        let strategy: StrategySpec = serde_json::from_value(config)?;
        strategy.validate()?;
        let window = Window {
            start_ns: *start,
            end_ns: end,
        };
        if !base.samples.iter().any(|s| window.contains(s.timestamp_ns)) {
            continue;
        }
        intervals
            .entry(version)
            .or_insert_with(|| (strategy, vec![]))
            .1
            .push(window);
    }
    if intervals.is_empty() {
        return consume(base);
    }
    for (version, (strategy, windows)) in intervals {
        let mut data = base.clone();
        data.market.identity.parameter_version = version;
        data.market.strategy = strategy;
        data.market.strategy_windows = Some(windows);
        consume(data)?;
    }
    Ok(())
}

pub fn decode_market(store: &Store, entry: &MarketEntry) -> Result<MarketData> {
    let mut data = decode_pricing_market(store, entry)?;
    data.market.strategy = recorded_strategy(&store.state.runs[&entry.market.identity.run_id])?;
    Ok(data)
}

pub fn decode_pricing_market(store: &Store, entry: &MarketEntry) -> Result<MarketData> {
    decode_rows(
        &store.state.runs[&entry.market.identity.run_id],
        entry,
        store.journal(entry)?.into_iter().map(Ok),
        usize::MAX,
    )
}
fn decode_rows(
    metadata: &Value,
    entry: &MarketEntry,
    journal: impl IntoIterator<Item = Result<Value>>,
    max_heap_bytes: usize,
) -> Result<MarketData> {
    let mut samples = vec![];
    let mut quotes = vec![];
    let mut settlement: Option<Settlement> = None;
    let mut watermark = i64::MIN;
    let mut reasons = vec![];
    if !entry.quote_records_enabled {
        reasons.push("complete_quote_history_not_recorded".into());
    }
    let dispatch_signals = metadata["signal_recording"] == "order_dispatch";
    let independent_signals = dispatch_signals || metadata["signal_recording"] == "order_signal";
    let mut signal_counts = BTreeMap::new();
    let mut dispatch_ids = std::collections::BTreeSet::new();
    let mut string_bytes = 0usize;
    for row in journal {
        let row = row?;
        if !dispatch_signals && independent_signals && row["kind"] == "order_signal" {
            let id = row["decision_id"]
                .as_str()
                .context("signal decision_id missing")?;
            let count = row["intents"]
                .as_array()
                .context("signal intents missing")?
                .len();
            ensure!(
                signal_counts.insert(id.to_owned(), count).is_none(),
                "重复 signal decision_id"
            );
            string_bytes += id.len() + 96;
        }
        if dispatch_signals && row["kind"] == "order_dispatch" {
            let id = row["client_order_id"]
                .as_str()
                .context("dispatch order id missing")?;
            if dispatch_ids.insert(id.to_owned()) {
                let decision = row["decision_id"]
                    .as_str()
                    .context("dispatch decision id missing")?;
                *signal_counts.entry(decision.to_owned()).or_default() += 1;
                string_bytes += id.len() + decision.len() + 128;
            }
        }
        match row["kind"].as_str().unwrap_or("") {
            "decision" => {
                let c = &row["context"];
                let m = &c["market"];
                let p = &c["pricing"];
                let bid = m["yes_bid"].as_f64().context("bid missing")?;
                let ask = m["yes_ask"].as_f64().context("ask missing")?;
                // 锁盘是否适合评价只取决于盘口，不受 pending_order 等策略状态影响。
                // 交叉或越界盘口仍交给 MarketData 校验报错，不能在这里一并吞掉。
                if (0.0..=1.0).contains(&bid) && bid == ask {
                    if !reasons.iter().any(|r| r == "locked_book_samples_excluded") {
                        reasons.push("locked_book_samples_excluded".into());
                    }
                    continue;
                }
                string_bytes += row["decision_id"].as_str().map_or(0, str::len)
                    + row["no_trade_reason"].as_str().map_or(0, str::len);
                samples.push(Sample {
                    id: row["decision_id"]
                        .as_str()
                        .context("decision_id missing")?
                        .into(),
                    timestamp_ns: row["evaluation_started_ns"]
                        .as_i64()
                        .or_else(|| c["execution"]["timestamp_ns"].as_i64())
                        .context("evaluation timestamp missing")?,
                    source_sequence: row["evaluation_sequence"]
                        .as_u64()
                        .or_else(|| row["audit_sequence"].as_u64()),
                    input_timestamp_ns: m["timestamp_ns"]
                        .as_i64()
                        .context("input timestamp missing")?,
                    fair: p["up_probability"].as_f64().context("fair missing")?,
                    raw_fair: p["raw_up_probability"].as_f64(),
                    bid,
                    ask,
                    quote_timestamp_ns: m
                        .get("book_timestamp_ns")
                        .unwrap_or(&m["book_timestamp_ns"])
                        .as_i64()
                        .context("book timestamp missing")?,
                    spot_age_ns: m["spot_age_ns"].as_i64(),
                    book_age_ns: m.get("book_age_ns").unwrap_or(&m["book_age_ns"]).as_i64(),
                    submitted_intents: if independent_signals {
                        signal_counts
                            .get(row["decision_id"].as_str().unwrap())
                            .copied()
                            .unwrap_or(0)
                    } else {
                        row["intents"].as_array().context("intents missing")?.len()
                    },
                    no_trade_reason: row["no_trade_reason"].as_str().map(str::to_owned),
                });
                if row["evaluation_started_ns"].is_null()
                    && !reasons.iter().any(|r| r == "legacy_evaluation_time_proxy")
                {
                    reasons.push("legacy_evaluation_time_proxy".into());
                }
            }
            "evaluation_quote" => {
                ensure!(
                    matches!(row["interval_ms"].as_u64(), Some(10 | 50 | 100)),
                    "评价报价采样仅支持 10ms/50ms/100ms"
                );
                let timestamp = row["timestamp_ns"]
                    .as_i64()
                    .context("quote timestamp missing")?;
                watermark = watermark.max(timestamp);
                quotes.push(Quote {
                    timestamp_ns: timestamp,
                    bid: serde_json::from_value(row["bid"].clone())?,
                    ask: serde_json::from_value(row["ask"].clone())?,
                    complete: row["complete"]
                        .as_bool()
                        .context("quote completeness missing")?,
                });
            }
            "evaluation_event" => {
                let event: pm_contracts::CanonicalEvent =
                    serde_json::from_value(row["event"].clone())?;
                event.validate()?;
                let time = event.envelope().ts_init_ns;
                match event {
                    pm_contracts::CanonicalEvent::MarketResolved(e) => {
                        update_settlement(
                            &mut settlement,
                            Settlement {
                                revision: time as u64,
                                confirmed_at_ns: time,
                                yes_value: if e.winning_outcome == pm_contracts::Outcome::Yes {
                                    1.0
                                } else {
                                    0.0
                                },
                                finalised: true,
                                source: "official_ws".into(),
                            },
                        )?;
                    }
                    _ => anyhow::bail!("不支持逐 tick 盘口评价，请使用 10ms/50ms/100ms 采样报价"),
                }
            }
            "evaluation_settlement" => update_settlement(
                &mut settlement,
                serde_json::from_value(row["settlement"].clone())?,
            )?,
            "evaluation_quote_gap" => {
                let reason = "transport_continuity_lost";
                if !reasons.iter().any(|r| r == reason) {
                    reasons.push(reason.into());
                }
            }
            _ => {}
        }
        ensure!(
            samples
                .capacity()
                .saturating_mul(std::mem::size_of::<Sample>())
                .saturating_add(
                    quotes
                        .capacity()
                        .saturating_mul(std::mem::size_of::<Quote>())
                )
                .saturating_add(string_bytes)
                <= max_heap_bytes,
            "单 slug 解码超过内存预算: {} ({} bytes)",
            entry.market.identity.slug,
            max_heap_bytes
        );
    }
    if independent_signals {
        for sample in &mut samples {
            sample.submitted_intents = signal_counts.get(&sample.id).copied().unwrap_or(0);
        }
    }
    samples.sort_by(|a, b| (a.timestamp_ns, &a.id).cmp(&(b.timestamp_ns, &b.id)));
    quotes.sort_by_key(|q| q.timestamp_ns);
    // EV 查询延迟后的本地可见盘口；complete 保留逐条录制的初始化状态。
    // 连接异常另存质量标记，不能追溯覆写整个 Slug 的报价，也不据此证明传输连续。
    let mut market = entry.market.clone();
    market.strategy = pm_evaluation::slug_summary::model_strategy_basis();
    market.strategy_windows = None;
    Ok(MarketData {
        market,
        samples,
        quotes,
        settlement,
        quote_watermark_ns: watermark,
        incomplete_reasons: reasons,
    })
}

pub fn update_settlement(current: &mut Option<Settlement>, new: Settlement) -> Result<()> {
    ensure!(
        (0.0..=1.0).contains(&new.yes_value) && !new.source.is_empty(),
        "invalid settlement"
    );
    if let Some(old) = current {
        if new.revision < old.revision {
            return Ok(());
        }
        if new.revision == old.revision {
            ensure!(*old == new, "相同结算版本内容冲突");
            return Ok(());
        }
    }
    *current = Some(new);
    Ok(())
}

pub fn record_market_id(record: &Value) -> Option<&str> {
    [
        "/market_id",
        "/context/market/market_id",
        "/context/market_id",
        "/intent/market_id",
        "/data/market_id",
    ]
    .into_iter()
    .find_map(|pointer| record.pointer(pointer).and_then(Value::as_str))
}

/// 只归一化读取副本；源归档、摘要和原生交易身份保持可审计。
pub fn normalize_market_record(
    record: &mut Value,
    definition: &pm_contracts::auxiliary::MarketDefinition,
) -> Result<()> {
    definition.validate()?;
    let key = definition.identity.key();
    for pointer in ["/context/market", "/context", "/intent", "/data", ""] {
        let Some(object) = record.pointer_mut(pointer).and_then(Value::as_object_mut) else {
            continue;
        };
        if let Some(native) = object
            .get("market_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
        {
            ensure!(
                native == definition.identity.native_market_id || native == key,
                "记录与市场定义身份不一致"
            );
            object.insert(
                "native_market_id".into(),
                definition.identity.native_market_id.clone().into(),
            );
            object.insert("market_id".into(), key.clone().into());
        }
    }
    record["market_key"] = key.into();
    if record["kind"] == "evaluation_market" {
        let context = &mut record["context"];
        ensure!(
            context["expiry_ns"].as_i64() == Some(definition.expiry_ns)
                && context["start_ns"].as_i64() == Some(definition.start_ns),
            "市场定义时间冲突"
        );
        context["definition"] = serde_json::to_value(definition)?;
    }
    Ok(())
}

pub fn market_from_record(run: &str, metadata: &Value, record: &Value) -> Result<Market> {
    let mut record = record.clone();
    if let Some(value) = record.get("definition") {
        let definition = serde_json::from_value(value.clone())?;
        normalize_market_record(&mut record, &definition)?;
    }
    market_from_context(run, metadata, &record["context"])
}

/// 从运行元数据与市场记录构造一致的市场身份，供评价与独立结算发现复用。
pub fn market_from_context(run: &str, metadata: &Value, context: &Value) -> Result<Market> {
    let slug = context["market_id"].as_str().context("market_id missing")?;
    let yes = context["yes_instrument_id"]
        .as_str()
        .context("yes instrument missing")?;
    let no = context["no_instrument_id"]
        .as_str()
        .context("no instrument missing")?;
    let definition: Option<pm_contracts::auxiliary::MarketDefinition> = context
        .get("definition")
        .cloned()
        .map(serde_json::from_value)
        .transpose()?;
    let (condition, yes_token, no_token) = if let Some(d) = &definition {
        d.validate()?;
        ensure!(
            slug == d.identity.key()
                && yes == d.outcomes[0].instrument_id
                && no == d.outcomes[1].instrument_id,
            "公共市场定义与上下文不一致"
        );
        (
            d.condition_id.clone().unwrap_or_default(),
            d.outcomes[0].token_id.clone().unwrap_or_default(),
            d.outcomes[1].token_id.clone().unwrap_or_default(),
        )
    } else {
        anyhow::bail!("missing Predict market definition")
    };
    let expiry = context["expiry_ns"].as_i64().context("expiry missing")?;
    Ok(Market {
        definition,
        strategy_windows: None,
        identity: Identity {
            run_id: run.into(),
            slug: slug.into(),
            model_version: {
                let version = metadata["pricing_model_version"]
                    .as_str()
                    .context("model version missing")?;
                match metadata["adjustment_id"].as_str() {
                    Some(id) => format!("{version}+{id}"),
                    None => version.into(),
                }
            },
            parameter_version: storage::fingerprint(&metadata["strategy"])?,
            sampling: match metadata.get("decision_sampling") {
                Some(sampling) => {
                    ensure!(
                        sampling["clock"] == "market.timestamp_ns"
                            && sampling["selection"] == "last_in_bucket",
                        "未知决策采样规则"
                    );
                    let interval = sampling["interval_ms"]
                        .as_u64()
                        .context("sampling interval missing")?;
                    ensure!(interval <= i64::MAX as u64 / 1_000_000, "采样间隔溢出");
                    pm_evaluation::sampling::identity(interval)
                }
                None => "event".into(),
            },
        },
        condition_id: condition,
        yes_token,
        no_token,
        start_ns: context["start_ns"]
            .as_i64()
            .unwrap_or(expiry - 300_000_000_000),
        expiry_ns: expiry,
        tick_size: context["tick_size"].as_f64().context("tick size missing")?,
        strategy: pm_evaluation::slug_summary::model_strategy_basis(),
    })
}

pub(crate) fn execution_candidate_strategy(metadata: &Value) -> Result<Option<StrategySpec>> {
    // Maker 的真实意图来自 order_dispatch，逐帧样本无法重建其排队和库存状态。
    if metadata["signal_recording"] == "order_dispatch" {
        return Ok(None);
    }
    recorded_strategy(metadata).map(Some)
}

fn recorded_strategy(metadata: &Value) -> Result<StrategySpec> {
    let mut strategy = metadata["strategy"].clone();
    ensure!(strategy.is_object(), "录制策略配置必须为对象");
    strategy["name"] = metadata["strategy_name"].clone();
    let strategy: StrategySpec = serde_json::from_value(strategy)?;
    strategy.validate()?;
    Ok(strategy)
}

#[test]
fn maker_dispatch_uses_execution_facts_without_inventing_static_candidates() {
    let dispatch = json!({
        "signal_recording": "order_dispatch",
        "strategy_name": "symmetric_maker_v1",
        "strategy": {"start_edge": 0.04}
    });
    assert!(execution_candidate_strategy(&dispatch).unwrap().is_none());
    assert!(recorded_strategy(&dispatch).is_err());
    let taker = json!({
        "signal_recording": "order_signal",
        "strategy_name": "taker_ioc_v1",
        "strategy": {}
    });
    assert!(matches!(
        execution_candidate_strategy(&taker).unwrap(),
        Some(StrategySpec::Taker(_))
    ));
}
