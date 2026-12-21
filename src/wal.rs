//! 预写日志（WAL），磁盘布局与 Python 版逐字节一致。
//!
//! ```text
//! b"JDBWAL1" + u16 version
//! record*
//!   u32 payload_len
//!   u32 crc32(payload)
//!   payload:
//!     u64 txid
//!     u8  op            1=put, 2=delete, 3=commit
//!     u32 coll_len + coll(utf-8)
//!     u32 id_len   + id(utf-8)
//!     u32 data_len + data(jsonb)
//! ```
//!
//! 同一个 txid 的 ops 连续写入，最后写一条 commit 记录；恢复时只应用
//! 看到 commit 的交易，文件尾部不完整记录会被忽略并截断。

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::errors::EngineError;
use crate::files::atomic_replace;

pub const WAL_MAGIC: &[u8; 7] = b"JDBWAL1";
pub const FORMAT_VERSION: u16 = 1;
pub const WAL_HEADER_SIZE: usize = 9;

pub const OP_PUT: u8 = 1;
pub const OP_DELETE: u8 = 2;
pub const OP_COMMIT: u8 = 3;

const MAX_RECORD: usize = 512 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq)]
pub struct WALOp {
    pub kind: u8,
    pub collection: String,
    pub doc_id: String,
    pub data: Vec<u8>,
}

impl WALOp {
    pub fn put(collection: impl Into<String>, doc_id: impl Into<String>, data: Vec<u8>) -> Self {
        WALOp {
            kind: OP_PUT,
            collection: collection.into(),
            doc_id: doc_id.into(),
            data,
        }
    }

    pub fn delete(collection: impl Into<String>, doc_id: impl Into<String>) -> Self {
        WALOp {
            kind: OP_DELETE,
            collection: collection.into(),
            doc_id: doc_id.into(),
            data: Vec::new(),
        }
    }
}

fn header_bytes() -> [u8; WAL_HEADER_SIZE] {
    let mut header = [0u8; WAL_HEADER_SIZE];
    header[..7].copy_from_slice(WAL_MAGIC);
    header[7..9].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    header
}

fn build_payload(txid: u64, kind: u8, collection: &str, doc_id: &str, data: &[u8]) -> Vec<u8> {
    let coll = collection.as_bytes();
    let ident = doc_id.as_bytes();
    let mut payload = Vec::with_capacity(8 + 1 + 12 + coll.len() + ident.len() + data.len());
    payload.extend_from_slice(&txid.to_le_bytes());
    payload.push(kind);
    payload.extend_from_slice(&(coll.len() as u32).to_le_bytes());
    payload.extend_from_slice(coll);
    payload.extend_from_slice(&(ident.len() as u32).to_le_bytes());
    payload.extend_from_slice(ident);
    payload.extend_from_slice(&(data.len() as u32).to_le_bytes());
    payload.extend_from_slice(data);
    payload
}

fn push_frame(buffer: &mut Vec<u8>, payload: &[u8]) -> Result<(), EngineError> {
    if payload.len() > MAX_RECORD {
        return Err(EngineError::Validation("WAL 单条记录过大".into()));
    }
    let crc = crc32fast::hash(payload);
    buffer.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buffer.extend_from_slice(&crc.to_le_bytes());
    buffer.extend_from_slice(payload);
    Ok(())
}

/// WAL 追加写入器。
pub struct WALWriter {
    path: PathBuf,
    file: File,
    closed: bool,
    bytes: u64,
}

impl WALWriter {
    /// 新建 WAL 文件（已存在则覆盖），先原子落盘再以追加方式打开。
    pub fn create(path: impl AsRef<Path>) -> Result<WALWriter, EngineError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let temp = path.with_file_name(format!(
            "{}.tmp",
            path.file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("wal")
        ));
        let result = (|| -> Result<(), EngineError> {
            let mut file = File::create(&temp)?;
            file.write_all(&header_bytes())?;
            file.flush()?;
            file.sync_all()?;
            drop(file);
            atomic_replace(&temp, &path)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        result?;
        let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
        file.seek(SeekFrom::End(0))?;
        Ok(WALWriter {
            path,
            file,
            closed: false,
            bytes: WAL_HEADER_SIZE as u64,
        })
    }

    /// 打开已存在的 WAL；文件不存在时自动创建。
    pub fn open(path: impl AsRef<Path>) -> Result<WALWriter, EngineError> {
        let path = path.as_ref().to_path_buf();
        if !path.exists() {
            return WALWriter::create(path);
        }
        let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
        let mut header = [0u8; WAL_HEADER_SIZE];
        file.seek(SeekFrom::Start(0))?;
        file.read_exact(&mut header).map_err(|_| {
            EngineError::WalCorruption(format!("WAL 头无效：{}", path.display()))
        })?;
        if header != header_bytes() {
            return Err(EngineError::WalCorruption(format!(
                "WAL 头无效：{}",
                path.display()
            )));
        }
        file.seek(SeekFrom::End(0))?;
        let bytes = file.metadata()?.len();
        Ok(WALWriter {
            path,
            file,
            closed: false,
            bytes,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 当前 WAL 文件字节数（用于按 WAL 大小触发刷盘/轮转）。
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// 追加一个事务（若干操作 + 一条 commit 记录），返回写入字节数。
    pub fn append_transaction(
        &mut self,
        txid: u64,
        ops: &[WALOp],
        sync: bool,
    ) -> Result<usize, EngineError> {
        if self.closed {
            return Err(EngineError::Closed("WALWriter 已关闭".into()));
        }
        let mut buffer = Vec::new();
        for op in ops {
            let payload = build_payload(
                txid,
                op.kind,
                &op.collection,
                &op.doc_id,
                &op.data,
            );
            push_frame(&mut buffer, &payload)?;
        }
        let commit = build_payload(txid, OP_COMMIT, "", "", &[]);
        push_frame(&mut buffer, &commit)?;
        self.file.write_all(&buffer)?;
        self.file.flush()?;
        self.bytes += buffer.len() as u64;
        if sync {
            // 同步文件数据与大小等元数据；断电恢复不依赖文件系统延迟写回。
            self.file.sync_all()?;
        }
        Ok(buffer.len())
    }

    /// 强制刷盘。
    pub fn sync(&mut self) -> Result<(), EngineError> {
        if !self.closed {
            self.file.flush()?;
            self.file.sync_all()?;
        }
        Ok(())
    }

    /// 关闭 WAL（幂等）。
    pub fn close(&mut self) {
        if self.closed {
            return;
        }
        let _ = self.file.flush();
        let _ = self.file.sync_all();
        self.closed = true;
    }
}

/// 读取已提交事务。
///
/// 返回 `(transactions, max_txid, valid_end)`。尾部不完整记录被忽略，
/// `valid_end` 指向最后一条完整记录之后，调用方据此截断后再追加；
/// 中间记录 CRC 错误直接抛错，避免静默丢已提交事务。
pub fn read_wal(
    path: impl AsRef<Path>,
    after_txid: u64,
) -> Result<(Vec<(u64, Vec<WALOp>)>, u64, u64), EngineError> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok((Vec::new(), 0, WAL_HEADER_SIZE as u64));
    }
    let mut file = File::open(path)?;
    let mut raw = Vec::new();
    file.read_to_end(&mut raw)?;
    if raw.len() < WAL_HEADER_SIZE {
        return Ok((Vec::new(), 0, WAL_HEADER_SIZE as u64));
    }
    if raw[..7] != *WAL_MAGIC {
        return Err(EngineError::WalCorruption(format!(
            "WAL 头无效：{}",
            path.display()
        )));
    }
    let version = u16::from_le_bytes([raw[7], raw[8]]);
    if version != FORMAT_VERSION {
        return Err(EngineError::WalCorruption(format!(
            "不支持的 WAL 版本：{version}"
        )));
    }
    let file_size = raw.len();
    let mut pending: std::collections::HashMap<u64, Vec<WALOp>> = std::collections::HashMap::new();
    let mut transactions: Vec<(u64, Vec<WALOp>)> = Vec::new();
    let mut max_txid = 0u64;
    let mut valid_end = WAL_HEADER_SIZE;
    let mut pos = WAL_HEADER_SIZE;
    loop {
        if pos + 8 > file_size {
            break;
        }
        let length = u32::from_le_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]) as usize;
        let crc = u32::from_le_bytes([raw[pos + 4], raw[pos + 5], raw[pos + 6], raw[pos + 7]]);
        pos += 8;
        let remaining = file_size - pos;
        if length > MAX_RECORD || length > remaining {
            break;
        }
        let payload = &raw[pos..pos + length];
        if crc32fast::hash(payload) != crc {
            // 最后一条记录刚好写满长度但内容被撕裂（断电 / 写入中断）时，
            // 允许把它当作不完整尾部丢弃；中间记录 CRC 失败仍必须报错，
            // 避免静默丢失已提交事务。
            if pos + length == file_size {
                break;
            }
            return Err(EngineError::WalCorruption("WAL 记录 CRC 校验失败".into()));
        }
        if payload.len() < 13 {
            return Err(EngineError::WalCorruption("WAL 记录过短".into()));
        }
        let txid = u64::from_le_bytes(payload[0..8].try_into().unwrap());
        let kind = payload[8];
        let mut cursor = 9usize;

        let read_name = |cursor: &mut usize, what: &str| -> Result<String, EngineError> {
            if *cursor + 4 > payload.len() {
                return Err(EngineError::WalCorruption("WAL 记录被截断".into()));
            }
            let len = u32::from_le_bytes(payload[*cursor..*cursor + 4].try_into().unwrap()) as usize;
            *cursor += 4;
            if len > payload.len() - *cursor {
                return Err(EngineError::WalCorruption(format!("WAL {what} 长度越界")));
            }
            let text = std::str::from_utf8(&payload[*cursor..*cursor + len]).map_err(|e| {
                EngineError::WalCorruption(format!("非法 {what} UTF-8：{e}"))
            })?;
            *cursor += len;
            Ok(text.to_string())
        };

        let collection = read_name(&mut cursor, "collection")?;
        let doc_id = read_name(&mut cursor, "doc_id")?;
        if cursor + 4 > payload.len() {
            return Err(EngineError::WalCorruption("WAL 记录被截断".into()));
        }
        let data_len =
            u32::from_le_bytes(payload[cursor..cursor + 4].try_into().unwrap()) as usize;
        cursor += 4;
        if data_len > payload.len() - cursor {
            return Err(EngineError::WalCorruption("WAL data 长度越界".into()));
        }
        let data = payload[cursor..cursor + data_len].to_vec();
        if cursor + data_len != payload.len() {
            return Err(EngineError::WalCorruption("WAL 记录长度不一致".into()));
        }
        max_txid = max_txid.max(txid);
        pos += length;
        if kind == OP_COMMIT {
            // 只有完整事务（含 commit 帧）才推进 valid_end；未提交的操作帧
            // 即使在崩溃前已完整写入，也会在下次打开时被安全截断。
            valid_end = pos;
            let ops = pending.remove(&txid).unwrap_or_default();
            if txid > after_txid && !ops.is_empty() {
                transactions.push((txid, ops));
            }
            continue;
        }
        if kind != OP_PUT && kind != OP_DELETE {
            return Err(EngineError::WalCorruption(format!("未知 WAL 操作：{kind}")));
        }
        pending.entry(txid).or_default().push(WALOp {
            kind,
            collection,
            doc_id,
            data,
        });
    }
    Ok((transactions, max_txid, valid_end as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jsonb::{dumps, loads};
    use crate::value::Value;

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("jdb-wal-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn 追加并读取事务() {
        let dir = temp_dir();
        let path = dir.join("wal-1.wal");
        let mut writer = WALWriter::create(&path).unwrap();
        let payload = dumps(&Value::object([("v", Value::Int(1))])).unwrap();
        writer
            .append_transaction(
                1,
                &[
                    WALOp::put("users", "u1", payload.clone()),
                    WALOp::delete("users", "u2"),
                ],
                false,
            )
            .unwrap();
        writer
            .append_transaction(2, &[WALOp::put("users", "u3", payload.clone())], false)
            .unwrap();
        writer.close();

        let (transactions, max_txid, valid_end) = read_wal(&path, 0).unwrap();
        assert_eq!(max_txid, 2);
        assert_eq!(transactions.len(), 2);
        assert_eq!(transactions[0].0, 1);
        assert_eq!(transactions[0].1.len(), 2);
        assert_eq!(transactions[1].1[0].doc_id, "u3");
        let decoded = loads(&transactions[1].1[0].data).unwrap();
        assert_eq!(decoded.get("v").unwrap().as_i64(), Some(1));
        assert_eq!(valid_end, std::fs::metadata(&path).unwrap().len());

        // after_txid 过滤。
        let (filtered, _, _) = read_wal(&path, 1).unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].0, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn 尾部半条记录被截断且不应用() {
        let dir = temp_dir();
        let path = dir.join("wal-tail.wal");
        let mut writer = WALWriter::create(&path).unwrap();
        writer
            .append_transaction(1, &[WALOp::put("t", "a", vec![0x00])], false)
            .unwrap();
        writer.close();

        // 人为追加一条不完整的记录（只有长度和部分 payload）。
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(&(100u32).to_le_bytes()).unwrap();
        file.write_all(&(0u32).to_le_bytes()).unwrap();
        file.write_all(b"partial").unwrap();
        file.flush().unwrap();
        drop(file);

        let (transactions, max_txid, valid_end) = read_wal(&path, 0).unwrap();
        assert_eq!(max_txid, 1);
        assert_eq!(transactions.len(), 1);
        let file_len = std::fs::metadata(&path).unwrap().len();
        assert!(valid_end < file_len);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn 中间记录损坏会报错() {
        let dir = temp_dir();
        let path = dir.join("wal-crc.wal");
        let mut writer = WALWriter::create(&path).unwrap();
        writer
            .append_transaction(1, &[WALOp::put("t", "a", vec![0x00])], false)
            .unwrap();
        writer.close();

        let mut bytes = std::fs::read(&path).unwrap();
        let index = WAL_HEADER_SIZE + 9;
        bytes[index] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        assert!(matches!(
            read_wal(&path, 0),
            Err(EngineError::WalCorruption(_))
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn 尾部整条记录_crc_损坏按未完成尾部截断() {
        let dir = temp_dir();
        let path = dir.join("wal-tail-crc.wal");
        let mut writer = WALWriter::create(&path).unwrap();
        writer
            .append_transaction(1, &[WALOp::put("t", "a", vec![0x00])], false)
            .unwrap();
        writer.close();

        let mut bytes = std::fs::read(&path).unwrap();
        // 损坏最后一条记录的 payload（commit 帧），长度字段保持完整。
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let (transactions, max_txid, valid_end) = read_wal(&path, 0).unwrap();
        // 该事务没有完整 commit，不能恢复；但不会让整个 WAL 打不开。
        assert!(transactions.is_empty());
        assert_eq!(max_txid, 1);
        assert_eq!(valid_end, WAL_HEADER_SIZE as u64);
        assert!(valid_end < bytes.len() as u64);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn 未提交的完整操作帧不会推进_valid_end() {
        let dir = temp_dir();
        let path = dir.join("wal-uncommitted.wal");
        let mut writer = WALWriter::create(&path).unwrap();
        writer
            .append_transaction(1, &[WALOp::put("t", "a", vec![0x00])], false)
            .unwrap();
        writer.close();

        let committed_len = std::fs::metadata(&path).unwrap().len();
        let mut raw = OpenOptions::new().append(true).open(&path).unwrap();
        let mut buffer = Vec::new();
        let payload = build_payload(2, OP_PUT, "t", "b", &[0x01]);
        push_frame(&mut buffer, &payload).unwrap();
        raw.write_all(&buffer).unwrap();
        raw.flush().unwrap();
        drop(raw);

        let (transactions, max_txid, valid_end) = read_wal(&path, 0).unwrap();
        assert_eq!(transactions.len(), 1);
        assert_eq!(transactions[0].0, 1);
        assert_eq!(max_txid, 2);
        assert_eq!(valid_end, committed_len);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
