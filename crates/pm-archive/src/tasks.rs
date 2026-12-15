use crate::files::atomic_write;
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub fn persist(directory: &Path, bytes: &[u8]) -> io::Result<PathBuf> {
    fs::create_dir_all(directory)?;
    let path = directory.join(format!("{:x}.json", Sha256::digest(bytes)));
    if path.exists() {
        if fs::read(&path)? != bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "任务哈希内容冲突",
            ));
        }
        return Ok(path);
    }
    match atomic_write(&path, bytes, false) {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            if fs::read(&path)? != bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "任务哈希内容冲突",
                ));
            }
        }
        result => result?,
    }
    Ok(path)
}
