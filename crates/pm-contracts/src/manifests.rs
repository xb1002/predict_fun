use serde::{Deserialize, Serialize};

use crate::events::current_schema_version;
use crate::validation::{non_empty, schema_version};
use crate::{ContractError, Result, Validate};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DatasetFile {
    pub relative_path: String,
    #[serde(
        deserialize_with = "deserialize_sha256",
        serialize_with = "serialize_sha256"
    )]
    pub sha256: String,
    pub byte_size: u64,
    #[serde(default)]
    pub row_count: Option<u64>,
}

impl Validate for DatasetFile {
    fn validate(&self) -> Result<()> {
        non_empty(&self.relative_path, "relative_path")?;
        if self.relative_path.starts_with(['/', '\\']) {
            return Err(ContractError::invalid("relative_path", "必须是相对路径"));
        }
        validate_sha256(&self.sha256)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DatasetManifest {
    pub dataset_id: String,
    pub source: String,
    pub created_at_ns: i64,
    pub ts_init_policy: String,
    pub start_ts_event_ns: i64,
    pub end_ts_event_ns: i64,
    pub files: Vec<DatasetFile>,
    #[serde(default = "current_schema_version")]
    pub canonical_schema_version: u32,
    #[serde(default = "current_schema_version")]
    pub schema_version: u32,
}

impl Validate for DatasetManifest {
    fn validate(&self) -> Result<()> {
        non_empty(&self.dataset_id, "dataset_id")?;
        non_empty(&self.source, "source")?;
        non_empty(&self.ts_init_policy, "ts_init_policy")?;
        schema_version(self.schema_version, "schema_version")?;
        schema_version(self.canonical_schema_version, "canonical_schema_version")?;
        if self.end_ts_event_ns < self.start_ts_event_ns {
            return Err(ContractError::invalid(
                "end_ts_event_ns",
                "不能早于 start_ts_event_ns",
            ));
        }
        self.files.validate()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ModuleVersion {
    pub name: String,
    pub version: String,
    pub git_commit: String,
}

impl Validate for ModuleVersion {
    fn validate(&self) -> Result<()> {
        non_empty(&self.name, "name")?;
        non_empty(&self.version, "version")?;
        non_empty(&self.git_commit, "git_commit")
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunManifest {
    pub run_id: String,
    pub dataset_id: String,
    pub config_digest: String,
    pub started_at_ns: i64,
    pub module_versions: Vec<ModuleVersion>,
    #[serde(default)]
    pub model_version: Option<String>,
    #[serde(default)]
    pub ended_at_ns: Option<i64>,
    #[serde(default = "current_schema_version")]
    pub schema_version: u32,
}

impl Validate for RunManifest {
    fn validate(&self) -> Result<()> {
        non_empty(&self.run_id, "run_id")?;
        non_empty(&self.dataset_id, "dataset_id")?;
        non_empty(&self.config_digest, "config_digest")?;
        if let Some(value) = &self.model_version {
            non_empty(value, "model_version")?;
        }
        schema_version(self.schema_version, "schema_version")?;
        if self.ended_at_ns.is_some_and(|end| end < self.started_at_ns) {
            return Err(ContractError::invalid(
                "ended_at_ns",
                "不能早于 started_at_ns",
            ));
        }
        self.module_versions.validate()
    }
}

fn validate_sha256(value: &str) -> Result<()> {
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(ContractError::invalid("sha256", "必须是 64 位十六进制摘要"));
    }
    Ok(())
}

fn deserialize_sha256<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<String, D::Error> {
    Ok(String::deserialize(deserializer)?.to_ascii_lowercase())
}

fn serialize_sha256<S: serde::Serializer>(
    value: &str,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&value.to_ascii_lowercase())
}
