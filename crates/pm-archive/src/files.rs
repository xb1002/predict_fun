use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

pub fn temporary_path(path: &Path) -> PathBuf {
    PathBuf::from(format!(
        "{}.tmp-{}-{}",
        path.display(),
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ))
}
pub fn new_file(path: &Path) -> io::Result<File> {
    OpenOptions::new().write(true).create_new(true).open(path)
}
pub fn publish_immutable(temporary: &Path, target: &Path) -> io::Result<()> {
    fs::hard_link(temporary, target)?;
    fs::remove_file(temporary)?;
    sync_parent(target)
}
pub fn atomic_write(path: &Path, bytes: &[u8], replace: bool) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "文件缺少父目录"))?;
    fs::create_dir_all(parent)?;
    let temporary = temporary_path(path);
    let mut file = new_file(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    if replace {
        fs::rename(&temporary, path)?;
        sync_parent(path)
    } else {
        let result = publish_immutable(&temporary, path);
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == io::ErrorKind::AlreadyExists)
        {
            fs::remove_file(&temporary)?;
        }
        result
    }
}
pub fn sync_parent(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(
        path.parent()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "文件缺少父目录"))?,
    )?
    .sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
pub fn repair_jsonl_tail(path: &Path) -> io::Result<u64> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let size = file.metadata()?.len();
    let mut cursor = size;
    while cursor > 0 {
        let len = cursor.min(64 * 1024);
        let start = cursor - len;
        file.seek(SeekFrom::Start(start))?;
        let mut bytes = vec![0; len as usize];
        file.read_exact(&mut bytes)?;
        if let Some(i) = bytes.iter().rposition(|b| *b == b'\n') {
            let valid = start + i as u64 + 1;
            file.set_len(valid)?;
            file.sync_all()?;
            return Ok(size - valid);
        }
        cursor = start;
    }
    file.set_len(0)?;
    file.sync_all()?;
    Ok(size)
}
pub fn walk(root: &Path) -> io::Result<Vec<PathBuf>> {
    walk_except(root, &[])
}

/// 只跳过根目录下指定的子目录，不改变更深层同名目录的遍历。
pub fn walk_except(root: &Path, excluded: &[&str]) -> io::Result<Vec<PathBuf>> {
    let mut files = vec![];
    if !root.exists() {
        return Ok(files);
    }
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            if excluded.iter().any(|name| entry.file_name() == *name) {
                continue;
            }
            files.extend(walk(&entry.path())?);
        } else if entry.file_type()?.is_file() {
            files.push(entry.path());
        }
    }
    files.sort();
    Ok(files)
}
pub fn sha256_file(path: &Path) -> io::Result<String> {
    let mut input = BufReader::new(File::open(path)?);
    let mut digest = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        let len = input.read(&mut buffer)?;
        if len == 0 {
            break;
        }
        digest.update(&buffer[..len]);
    }
    Ok(format!("{:x}", digest.finalize()))
}
pub fn validate_path(root: &Path, path: &Path) -> io::Result<()> {
    let root = root.canonicalize()?;
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "任务路径缺少父目录"))?
        .canonicalize()?;
    if !parent.starts_with(&root) || (path.exists() && !path.canonicalize()?.starts_with(&root)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "任务路径超出归档目录",
        ));
    }
    Ok(())
}

pub struct DirectoryLock {
    file: File,
}
impl DirectoryLock {
    pub fn acquire(path: PathBuf) -> io::Result<Self> {
        Self::acquire_with_timeout(path, Duration::ZERO)
    }
    pub(crate) fn acquire_with_timeout(path: PathBuf, timeout: Duration) -> io::Result<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        let started = Instant::now();
        loop {
            match file.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) if timeout.is_zero() => {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "目录已有工作进程",
                    ));
                }
                Err(std::fs::TryLockError::WouldBlock) => {
                    let remaining = timeout.saturating_sub(started.elapsed());
                    if remaining.is_zero() {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            format!("等待目录锁超时: {}", path.display()),
                        ));
                    }
                    std::thread::sleep(Duration::from_millis(50).min(remaining));
                }
                Err(std::fs::TryLockError::Error(error)) => return Err(error),
            }
        }
        // 覆写已有锁文件的块，避免满盘时先截断、再申请块导致安全清理也拿不到锁。
        file.rewind()?;
        write!(file, "{}", std::process::id())?;
        let length = file.stream_position()?;
        file.set_len(length)?;
        file.sync_all()?;
        Ok(Self { file })
    }
}
impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}
