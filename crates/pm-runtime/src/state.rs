use anyhow::Result;
use std::{
    fs::{File, OpenOptions},
    path::Path,
};
pub mod compaction;
pub fn lock(directory: &Path) -> Result<File> {
    std::fs::create_dir_all(directory)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join(".runtime.lock"))?;
    lock.try_lock()
        .map_err(|_| anyhow::anyhow!("已有进程使用该 stateDir"))?;
    Ok(lock)
}
