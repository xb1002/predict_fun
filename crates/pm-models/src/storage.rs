use crate::{Result, error::ensure};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
};

pub(crate) fn create_artifact_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)?;
    }
    fs::create_dir(path)?;
    Ok(())
}

pub(crate) fn create_file(path: &Path) -> Result<File> {
    Ok(OpenOptions::new().write(true).create_new(true).open(path)?)
}

pub(crate) fn write_manifest<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let value = pm_contracts::to_primitive(value)
        .map_err(|error| crate::ModelError::external("manifest 编码", error))?;
    let mut file = create_file(&path.join("manifest.json"))?;
    serde_json::to_writer_pretty(&mut file, &value)?;
    file.write_all(b"\n")?;
    Ok(())
}

pub(crate) fn read_manifest<T: DeserializeOwned>(path: &Path) -> Result<T> {
    Ok(serde_json::from_reader(File::open(
        path.join("manifest.json"),
    )?)?)
}

pub(crate) fn local_file(name: &str) -> Result<()> {
    let mut components = Path::new(name).components();
    ensure(
        matches!(components.next(), Some(std::path::Component::Normal(_)))
            && components.next().is_none(),
        "artifact 文件名必须是当前目录内的单个文件名",
    )
}

pub(crate) fn verified_file(
    directory: &Path,
    name: &str,
    bytes: u64,
    sha256: &str,
) -> Result<Vec<u8>> {
    local_file(name)?;
    let data = fs::read(directory.join(name))?;
    ensure(
        data.len() as u64 == bytes && crate::sha256(&data) == sha256,
        "artifact 文件长度或 SHA256 不匹配",
    )?;
    Ok(data)
}
