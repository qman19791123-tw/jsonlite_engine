//! 不可变 Segment 文件格式（与 Python 版逐字节一致）。
//!
//! ```text
//! [header]  b"JDBSEG1" + u16 version
//! [record]* u32 body_len / u32 crc32(body) / body:
//!             u8 flags(1=put,2=tombstone) / u64 seq /
//!             u32 coll_len + coll / u32 id_len + id / u32 data_len + data
//! [footer]  b"JDBIDX1" + u16 version + u32 count +
//!           count*(u32 coll_len + coll, u32 id_len + id, u64 offset,
//!                  u32 length, u64 seq, u8 flags) +
//!           u32 footer_crc + u32 footer_len
//! ```

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use parking_lot::Mutex;

use crate::errors::EngineError;
use crate::files::atomic_replace;

pub const SEGMENT_MAGIC: &[u8; 7] = b"JDBSEG1";
pub const FOOTER_MAGIC: &[u8; 7] = b"JDBIDX1";
pub const FORMAT_VERSION: u16 = 1;

pub const FLAG_PUT: u8 = 1;
pub const FLAG_TOMBSTONE: u8 = 2;

pub const SEGMENT_HEADER_SIZE: usize = 9;
const MAX_RECORD: usize = 512 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentEntry {
    pub offset: u64,
    pub length: u32,
    pub seq: u64,
    pub flags: u8,
}

fn header_bytes() -> [u8; SEGMENT_HEADER_SIZE] {
    let mut header = [0u8; SEGMENT_HEADER_SIZE];
    header[..7].copy_from_slice(SEGMENT_MAGIC);
    header[7..9].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    header
}

fn record_body(collection: &str, doc_id: &str, seq: u64, flags: u8, data: &[u8]) -> Vec<u8> {
    let coll = collection.as_bytes();
    let ident = doc_id.as_bytes();
    let mut body = Vec::with_capacity(9 + 12 + coll.len() + ident.len() + data.len());
    body.push(flags);
    body.extend_from_slice(&seq.to_le_bytes());
    body.extend_from_slice(&(coll.len() as u32).to_le_bytes());
    body.extend_from_slice(coll);
    body.extend_from_slice(&(ident.len() as u32).to_le_bytes());
    body.extend_from_slice(ident);
    body.extend_from_slice(&(data.len() as u32).to_le_bytes());
    body.extend_from_slice(data);
    body
}

/// Segment 写入器：先写临时文件，`finish` 时原子替换为最终文件。
pub struct SegmentWriter {
    temp_path: PathBuf,
    final_path: PathBuf,
    file: Option<File>,
    offset: u64,
    entries: Vec<((String, String), SegmentEntry)>,
    closed: bool,
}

impl SegmentWriter {
    pub fn create(
        temp_path: impl AsRef<Path>,
        final_path: impl AsRef<Path>,
    ) -> Result<SegmentWriter, EngineError> {
        let temp_path = temp_path.as_ref().to_path_buf();
        let final_path = final_path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp_path)?;
        file.write_all(&header_bytes())?;
        Ok(SegmentWriter {
            temp_path,
            final_path,
            file: Some(file),
            offset: SEGMENT_HEADER_SIZE as u64,
            entries: Vec::new(),
            closed: false,
        })
    }

    pub fn add(
        &mut self,
        collection: &str,
        doc_id: &str,
        seq: u64,
        flags: u8,
        data: &[u8],
    ) -> Result<SegmentEntry, EngineError> {
        let body = record_body(collection, doc_id, seq, flags, data);
        if body.len() > MAX_RECORD {
            return Err(EngineError::Validation("单条记录过大".into()));
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| EngineError::Closed("SegmentWriter 已关闭".into()))?;
        let mut record = Vec::with_capacity(body.len() + 8);
        record.extend_from_slice(&(body.len() as u32).to_le_bytes());
        record.extend_from_slice(&crc32fast::hash(&body).to_le_bytes());
        record.extend_from_slice(&body);
        file.write_all(&record)?;
        let entry = SegmentEntry {
            offset: self.offset,
            length: record.len() as u32,
            seq,
            flags,
        };
        self.offset += record.len() as u64;
        self.entries
            .push(((collection.to_string(), doc_id.to_string()), entry));
        Ok(entry)
    }

    /// 写 footer 并原子替换为最终文件，返回条目表。
    pub fn finish(mut self) -> Result<Vec<((String, String), SegmentEntry)>, EngineError> {
        if self.closed {
            return Err(EngineError::Closed("SegmentWriter 已关闭".into()));
        }
        let mut footer: Vec<u8> = Vec::new();
        footer.extend_from_slice(FOOTER_MAGIC);
        footer.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        footer.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for ((collection, doc_id), entry) in &self.entries {
            let coll = collection.as_bytes();
            let ident = doc_id.as_bytes();
            footer.extend_from_slice(&(coll.len() as u32).to_le_bytes());
            footer.extend_from_slice(coll);
            footer.extend_from_slice(&(ident.len() as u32).to_le_bytes());
            footer.extend_from_slice(ident);
            footer.extend_from_slice(&entry.offset.to_le_bytes());
            footer.extend_from_slice(&entry.length.to_le_bytes());
            footer.extend_from_slice(&entry.seq.to_le_bytes());
            footer.push(entry.flags);
        }
        let footer_crc = crc32fast::hash(&footer);
        let footer_len = footer.len() as u32;

        let mut file = self
            .file
            .take()
            .ok_or_else(|| EngineError::Closed("SegmentWriter 已关闭".into()))?;
        file.write_all(&footer)?;
        file.write_all(&footer_crc.to_le_bytes())?;
        file.write_all(&footer_len.to_le_bytes())?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        self.closed = true;
        atomic_replace(&self.temp_path, &self.final_path)?;
        Ok(std::mem::take(&mut self.entries))
    }

    /// 放弃写入并删除临时文件。
    pub fn abort(mut self) {
        self.file.take();
        self.closed = true;
        let _ = std::fs::remove_file(&self.temp_path);
    }
}

impl Drop for SegmentWriter {
    fn drop(&mut self) {
        if !self.closed {
            self.file.take();
            let _ = std::fs::remove_file(&self.temp_path);
        }
    }
}

/// 已落盘的不可变 Segment：启动时只加载 footer 索引。
pub struct Segment {
    path: PathBuf,
    file: Mutex<File>,
    file_size: u64,
    entries: Vec<((String, String), SegmentEntry)>,
    index: HashMap<(String, String), SegmentEntry>,
}

impl Segment {
    pub fn open(path: impl AsRef<Path>) -> Result<Segment, EngineError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new().read(true).open(&path)?;
        let file_size = file.metadata()?.len();
        if file_size < (SEGMENT_HEADER_SIZE + 8) as u64 {
            return Err(EngineError::SegmentCorruption(format!(
                "Segment 文件过小：{}",
                path.display()
            )));
        }
        let mut header = [0u8; SEGMENT_HEADER_SIZE];
        file.seek(SeekFrom::Start(0))?;
        file.read_exact(&mut header)?;
        if header != header_bytes() {
            return Err(EngineError::SegmentCorruption(format!(
                "Segment 头无效：{}",
                path.display()
            )));
        }

        file.seek(SeekFrom::End(-8))?;
        let mut tail = [0u8; 8];
        file.read_exact(&mut tail)?;
        let footer_crc = u32::from_le_bytes(tail[0..4].try_into().unwrap());
        let footer_len = u32::from_le_bytes(tail[4..8].try_into().unwrap()) as u64;
        let footer_start = file_size
            .checked_sub(8)
            .and_then(|value| value.checked_sub(footer_len))
            .ok_or_else(|| {
                EngineError::SegmentCorruption(format!(
                    "Segment footer 长度无效：{}",
                    path.display()
                ))
            })?;
        if footer_start < SEGMENT_HEADER_SIZE as u64 || footer_len > file_size {
            return Err(EngineError::SegmentCorruption(format!(
                "Segment footer 长度无效：{}",
                path.display()
            )));
        }
        file.seek(SeekFrom::Start(footer_start))?;
        let mut footer = vec![0u8; footer_len as usize];
        file.read_exact(&mut footer)?;
        if crc32fast::hash(&footer) != footer_crc {
            return Err(EngineError::SegmentCorruption(format!(
                "Segment footer CRC 校验失败：{}",
                path.display()
            )));
        }
        if !footer.starts_with(FOOTER_MAGIC) {
            return Err(EngineError::SegmentCorruption(format!(
                "Segment footer 标记无效：{}",
                path.display()
            )));
        }
        let mut pos = FOOTER_MAGIC.len();
        if pos + 6 > footer.len() {
            return Err(EngineError::SegmentCorruption("Segment footer 被截断".into()));
        }
        let version = u16::from_le_bytes([footer[pos], footer[pos + 1]]);
        let count = u32::from_le_bytes([
            footer[pos + 2],
            footer[pos + 3],
            footer[pos + 4],
            footer[pos + 5],
        ]) as usize;
        pos += 6;
        if version != FORMAT_VERSION {
            return Err(EngineError::SegmentCorruption(format!(
                "不支持的 Segment 版本：{version}"
            )));
        }
        if count > footer.len() / 21 + 1 {
            return Err(EngineError::SegmentCorruption(
                "Segment footer 条目数量异常".into(),
            ));
        }
        let mut entries: Vec<((String, String), SegmentEntry)> = Vec::with_capacity(count);
        let mut index = HashMap::with_capacity(count);
        for _ in 0..count {
            let read_name = |pos: &mut usize, what: &str| -> Result<String, EngineError> {
                if *pos + 4 > footer.len() {
                    return Err(EngineError::SegmentCorruption(
                        "Segment footer 条目被截断".into(),
                    ));
                }
                let len = u32::from_le_bytes(footer[*pos..*pos + 4].try_into().unwrap()) as usize;
                *pos += 4;
                if len > footer.len() - *pos {
                    return Err(EngineError::SegmentCorruption(format!(
                        "Segment footer {what} 越界"
                    )));
                }
                let text = std::str::from_utf8(&footer[*pos..*pos + len]).map_err(|e| {
                    EngineError::SegmentCorruption(format!("非法 {what} UTF-8：{e}"))
                })?;
                *pos += len;
                Ok(text.to_string())
            };
            let collection = read_name(&mut pos, "collection")?;
            let doc_id = read_name(&mut pos, "doc_id")?;
            if pos + 21 > footer.len() {
                return Err(EngineError::SegmentCorruption(
                    "Segment footer 条目被截断".into(),
                ));
            }
            let offset = u64::from_le_bytes(footer[pos..pos + 8].try_into().unwrap());
            let length = u32::from_le_bytes(footer[pos + 8..pos + 12].try_into().unwrap());
            let seq = u64::from_le_bytes(footer[pos + 12..pos + 20].try_into().unwrap());
            let flags = footer[pos + 20];
            pos += 21;
            if offset < SEGMENT_HEADER_SIZE as u64
                || offset.saturating_add(length as u64) > footer_start
            {
                return Err(EngineError::SegmentCorruption(
                    "Segment 条目偏移越界".into(),
                ));
            }
            let entry = SegmentEntry {
                offset,
                length,
                seq,
                flags,
            };
            index.insert((collection.clone(), doc_id.clone()), entry);
            entries.push(((collection, doc_id), entry));
        }
        if pos != footer.len() {
            return Err(EngineError::SegmentCorruption(
                "Segment footer 尾部存在多余字节".into(),
            ));
        }
        Ok(Segment {
            path,
            file: Mutex::new(file),
            file_size,
            entries,
            index,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn entries(&self) -> &Vec<((String, String), SegmentEntry)> {
        &self.entries
    }

    pub fn entry(&self, key: &(String, String)) -> Option<SegmentEntry> {
        self.index.get(key).copied()
    }

    /// 读取并校验一条记录；tombstone 返回 `None`。
    pub fn read_document(
        &self,
        collection: &str,
        doc_id: &str,
        entry: SegmentEntry,
    ) -> Result<Option<Vec<u8>>, EngineError> {
        if entry.flags == FLAG_TOMBSTONE {
            return Ok(None);
        }
        if (entry.length as usize) < 8 {
            return Err(EngineError::SegmentCorruption(
                "Segment 记录长度无效".into(),
            ));
        }
        let mut file = self.file.lock();
        file.seek(SeekFrom::Start(entry.offset))?;
        let mut frame = [0u8; 8];
        file.read_exact(&mut frame).map_err(|_| {
            EngineError::SegmentCorruption(format!(
                "Segment 文件被截断：{}",
                self.path.display()
            ))
        })?;
        let total_len = u32::from_le_bytes(frame[0..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(frame[4..8].try_into().unwrap());
        if total_len > MAX_RECORD || 8 + total_len as u64 > self.file_size {
            return Err(EngineError::SegmentCorruption(
                "Segment 记录长度越界".into(),
            ));
        }
        let mut body = vec![0u8; total_len];
        file.read_exact(&mut body).map_err(|_| {
            EngineError::SegmentCorruption(format!(
                "Segment 文件被截断：{}",
                self.path.display()
            ))
        })?;
        drop(file);
        if crc32fast::hash(&body) != crc {
            return Err(EngineError::SegmentCorruption(
                "Segment 记录 CRC 校验失败".into(),
            ));
        }
        if body.len() < 13 {
            return Err(EngineError::SegmentCorruption("Segment 记录过短".into()));
        }
        let flags = body[0];
        let seq = u64::from_le_bytes(body[1..9].try_into().unwrap());
        let mut pos = 9usize;
        let read_name = |pos: &mut usize, what: &str| -> Result<String, EngineError> {
            if *pos + 4 > body.len() {
                return Err(EngineError::SegmentCorruption("Segment 记录被截断".into()));
            }
            let len = u32::from_le_bytes(body[*pos..*pos + 4].try_into().unwrap()) as usize;
            *pos += 4;
            if len > body.len() - *pos {
                return Err(EngineError::SegmentCorruption(format!(
                    "Segment {what} 长度越界"
                )));
            }
            let text = std::str::from_utf8(&body[*pos..*pos + len])
                .map_err(|e| EngineError::SegmentCorruption(format!("非法 {what} UTF-8：{e}")))?;
            *pos += len;
            Ok(text.to_string())
        };
        let stored_coll = read_name(&mut pos, "collection")?;
        let stored_id = read_name(&mut pos, "doc_id")?;
        if pos + 4 > body.len() {
            return Err(EngineError::SegmentCorruption("Segment 记录被截断".into()));
        }
        let data_len = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if data_len > body.len() - pos {
            return Err(EngineError::SegmentCorruption(
                "Segment data 长度越界".into(),
            ));
        }
        let data = body[pos..pos + data_len].to_vec();
        if pos + data_len != body.len() {
            return Err(EngineError::SegmentCorruption(
                "Segment 记录长度不一致".into(),
            ));
        }
        if stored_coll != collection
            || stored_id != doc_id
            || seq != entry.seq
            || flags != entry.flags
        {
            return Err(EngineError::SegmentCorruption(
                "Segment 索引与记录元数据不一致".into(),
            ));
        }
        if flags == FLAG_PUT {
            Ok(Some(data))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("jdb-seg-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn 写入重新打开并读取() {
        let dir = temp_dir();
        let final_path = dir.join("seg-1.jdb");
        let temp_path = dir.join("seg-1.jdb.tmp");
        let mut writer = SegmentWriter::create(&temp_path, &final_path).unwrap();
        writer.add("users", "u1", 1, FLAG_PUT, b"payload-1").unwrap();
        writer.add("users", "u2", 2, FLAG_TOMBSTONE, b"").unwrap();
        let entries = writer.finish().unwrap();
        assert_eq!(entries.len(), 2);
        assert!(!temp_path.exists());

        let segment = Segment::open(&final_path).unwrap();
        assert_eq!(segment.entries().len(), 2);
        let entry = segment.entry(&("users".into(), "u1".into())).unwrap();
        assert_eq!(
            segment.read_document("users", "u1", entry).unwrap(),
            Some(b"payload-1".to_vec())
        );
        let tomb = segment.entry(&("users".into(), "u2".into())).unwrap();
        assert!(segment.read_document("users", "u2", tomb).unwrap().is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn footer_损坏会报错() {
        let dir = temp_dir();
        let final_path = dir.join("seg-bad.jdb");
        let temp_path = dir.join("seg-bad.jdb.tmp");
        let mut writer = SegmentWriter::create(&temp_path, &final_path).unwrap();
        writer.add("t", "a", 1, FLAG_PUT, b"x").unwrap();
        writer.finish().unwrap();

        let mut bytes = std::fs::read(&final_path).unwrap();
        let len = bytes.len();
        bytes[len - 12] ^= 0xFF;
        std::fs::write(&final_path, &bytes).unwrap();
        assert!(matches!(
            Segment::open(&final_path),
            Err(EngineError::SegmentCorruption(_))
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
