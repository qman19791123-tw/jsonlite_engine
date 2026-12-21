//! 文件系统辅助：进程独占锁、目录 fsync、原子写。

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use fs2::FileExt;

/// 跨进程独占锁；进程退出时由操作系统自动释放。
///
/// 与 Python 版一致：锁文件为空时先写入一个 `\0`，再锁定第 0 字节。
pub struct ProcessLock {
    path: PathBuf,
    file: Option<File>,
}

impl ProcessLock {
    pub fn new(path: impl AsRef<Path>) -> Self {
        ProcessLock {
            path: path.as_ref().to_path_buf(),
            file: None,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 尝试获取独占锁；已被占用时返回 `WouldBlock` 类错误。
    pub fn acquire(&mut self) -> Result<(), std::io::Error> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&self.path)?;
        let length = file.metadata()?.len();
        if length == 0 {
            file.write_all(b"\0")?;
            file.flush()?;
        }
        file.seek(SeekFrom::Start(0))?;
        file.try_lock_exclusive()?;
        self.file = Some(file);
        Ok(())
    }

    /// 释放锁（幂等）。
    pub fn release(&mut self) {
        if let Some(file) = self.file.take() {
            let _ = file.unlock();
        }
    }
}

impl Drop for ProcessLock {
    fn drop(&mut self) {
        self.release();
    }
}

/// 尽力 fsync 目录；Windows 不支持时忽略。
pub fn fsync_dir(path: &Path) {
    #[cfg(unix)]
    {
        if let Ok(handle) = File::open(path) {
            let _ = handle.sync_all();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// 原子替换目标文件（同目录 rename），并尽力刷新目录元数据。
pub fn atomic_replace(source: &Path, target: &Path) -> std::io::Result<()> {
    fs::rename(source, target)?;
    if let Some(parent) = target.parent() {
        fsync_dir(parent);
    }
    Ok(())
}

/// 先写临时文件再原子替换，避免崩溃后出现半截文件。
pub fn atomic_write_bytes(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "路径缺少父目录"))?;
    fs::create_dir_all(parent)?;
    let temp_name = format!(
        "{}.{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("file"),
        uuid::Uuid::new_v4().simple()
    );
    let temp = parent.join(temp_name);
    let result = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)?;
        file.write_all(data)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        atomic_replace(&temp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

/// 原子写入 UTF-8 文本。
pub fn atomic_write_text(path: &Path, text: &str) -> std::io::Result<()> {
    atomic_write_bytes(path, text.as_bytes())
}

/// 不可变文件（segment/blob）备份：优先硬链接（同文件系统 O(1)，不阻塞写入），
/// 跨设备等失败情况回退到同步复制。
pub fn link_or_copy_file(source: &Path, target: &Path) -> std::io::Result<u64> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::hard_link(source, target) {
        Ok(()) => {
            let bytes = fs::metadata(target).map(|item| item.len()).unwrap_or(0);
            Ok(bytes)
        }
        Err(_) => copy_file_synced(source, target),
    }
}

/// 复制普通文件到目标路径，落盘后刷新目标父目录；用于在线备份。
pub fn copy_file_synced(source: &Path, target: &Path) -> std::io::Result<u64> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let bytes = fs::copy(source, target)?;
    // 备份文件必须真正落盘，随后才能把备份目录原子改名发布。
    // 以可写句柄打开：Windows 的 FlushFileBuffers（sync_all）需要写权限，
    // 只读句柄会返回 ACCESS_DENIED。
    let file = OpenOptions::new().write(true).open(target)?;
    file.sync_all()?;
    drop(file);
    if let Some(parent) = target.parent() {
        fsync_dir(parent);
    }
    Ok(bytes)
}

/// 删除文件（不存在时忽略）。
pub fn remove_if_exists(path: &Path) {
    let _ = fs::remove_file(path);
}

/// 读取整个文件（不存在时返回空 Vec）。
pub fn read_file(path: &Path) -> std::io::Result<Vec<u8>> {
    let mut file = File::open(path)?;
    let mut buffer = Vec::new();
    file.read_to_end(&mut buffer)?;
    Ok(buffer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("jdb-files-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn 原子写与读取() {
        let dir = temp_dir();
        let path = dir.join("manifest.json");
        atomic_write_text(&path, "{\"a\":1}").unwrap();
        assert_eq!(read_file(&path).unwrap(), b"{\"a\":1}");
        atomic_write_text(&path, "{}").unwrap();
        assert_eq!(read_file(&path).unwrap(), b"{}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn 进程锁互斥() {
        let dir = temp_dir();
        let path = dir.join(".lock");
        let mut first = ProcessLock::new(&path);
        first.acquire().expect("首次加锁应成功");
        let mut second = ProcessLock::new(&path);
        assert!(second.acquire().is_err(), "第二次加锁应失败");
        first.release();
        second.acquire().expect("释放后应能加锁");
        let _ = fs::remove_dir_all(&dir);
    }
}
