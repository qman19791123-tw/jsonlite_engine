//! 单机存储内核：WAL + MemTable + 不可变 Segment + MVCC 快照 + 行锁。
//!
//! 与 Python 版 `engine/engine.py` 行为对齐：
//! - 事务开始时固定 `snapshot_seq`，提交时检查写冲突；
//! - 提交先追加 WAL 再应用到 MemTable；
//! - MemTable 超限刷成 Segment 并切换新 WAL；
//! - 启动时只加载 Segment footer，再重放 WAL 中已提交的交易；
//! - 行锁粒度为文档，支持等待超时与死锁检测；
//! - 有活动快照时禁止 compaction。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};

use crate::cache::{BlockCache, CacheStats};
use crate::errors::EngineError;
use crate::files::{
    atomic_write_text, copy_file_synced, fsync_dir, link_or_copy_file, remove_if_exists, ProcessLock,
};
use crate::jsonb;
use crate::segment::{Segment, SegmentEntry, SegmentWriter, FLAG_PUT, FLAG_TOMBSTONE};
use crate::value::Value;
use crate::wal::{read_wal, WALOp, WALWriter, OP_DELETE, OP_PUT, WAL_HEADER_SIZE};

pub const MANIFEST_FILE: &str = "manifest.json";
pub const FORMAT_NAME: &str = "jsonlite-engine";
pub const FORMAT_VERSION: u32 = 1;
pub const SEGMENTS_DIR: &str = "segments";
pub const WAL_DIR: &str = "wal";

/// 引擎配置。
#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub cache_bytes: usize,
    pub memtable_bytes: usize,
    /// 活跃 WAL 超过该字节数时提前把 MemTable 刷成 Segment 并轮转删除旧 WAL；
    /// 避免同一文档反复更新时 MemTable 不超限但 WAL 无限增长。
    pub wal_bytes: usize,
    pub sync_writes: bool,
    pub max_document_bytes: usize,
    /// 达到该 Segment 数量后自动 compaction；0 表示关闭。
    pub compact_segments: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        EngineConfig {
            cache_bytes: 64 * 1024 * 1024,
            memtable_bytes: 8 * 1024 * 1024,
            wal_bytes: 4 * 1024 * 1024,
            sync_writes: true,
            max_document_bytes: 16 * 1024 * 1024,
            compact_segments: 8,
        }
    }
}

impl EngineConfig {
    /// 规范化配置，防止非法值。
    fn normalized(mut self) -> EngineConfig {
        self.memtable_bytes = self.memtable_bytes.max(1);
        self.wal_bytes = self.wal_bytes.max(1);
        self.max_document_bytes = self.max_document_bytes.max(1024);
        self
    }
}

/// manifest.json 的内存表示。
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Manifest {
    format: String,
    version: u32,
    checkpoint_lsn: u64,
    next_lsn: u64,
    segments: Vec<String>,
    wal_file: String,
    #[serde(default)]
    collections: Vec<String>,
}

impl Default for Manifest {
    fn default() -> Self {
        Manifest {
            format: FORMAT_NAME.to_string(),
            version: FORMAT_VERSION,
            checkpoint_lsn: 0,
            next_lsn: 1,
            segments: Vec::new(),
            wal_file: String::new(),
            collections: Vec::new(),
        }
    }
}

/// 文档在存储中的最新位置。
#[derive(Clone, Debug)]
struct Location {
    seq: u64,
    segment: Option<String>,
    offset: u64,
    length: u32,
    flags: u8,
}

/// 版本链中的一版。
#[derive(Clone, Debug)]
enum VersionSource {
    /// 尚未刷盘的 MemTable 文档。
    Mem(Value),
    /// 已落盘 Segment 记录。
    Seg(Location),
    /// 删除标记。
    Tombstone,
}

#[derive(Clone, Debug)]
struct Version {
    seq: u64,
    source: VersionSource,
}

#[derive(Clone, Debug)]
struct MemEntry {
    seq: u64,
    document: Option<Value>,
    tombstone: bool,
    size: usize,
}

/// 事务暂存的一次写入。
#[derive(Clone, Debug)]
struct StagedOp {
    kind: u8,
    collection: String,
    doc_id: String,
    payload: Vec<u8>,
    document: Option<Value>,
    size: usize,
}

struct State {
    closed: bool,
    failed: bool,
    segments: HashMap<String, Arc<Segment>>,
    latest: HashMap<(String, String), Location>,
    versions: HashMap<(String, String), Vec<Version>>,
    mem: HashMap<(String, String), MemEntry>,
    mem_bytes: usize,
    active_snapshots: usize,
    last_seq: u64,
    next_lsn: u64,
    collections: BTreeSet<String>,
    manifest: Manifest,
    wal: Option<WALWriter>,
    wal_path: Option<PathBuf>,
    wal_valid_end: Option<u64>,
    cache: BlockCache,
    segment_max_seq: u64,
}

impl State {
    fn new(cache_bytes: usize) -> State {
        State {
            closed: false,
            failed: false,
            segments: HashMap::new(),
            latest: HashMap::new(),
            versions: HashMap::new(),
            mem: HashMap::new(),
            mem_bytes: 0,
            active_snapshots: 0,
            last_seq: 0,
            next_lsn: 1,
            collections: BTreeSet::new(),
            manifest: Manifest::default(),
            wal: None,
            wal_path: None,
            wal_valid_end: None,
            cache: BlockCache::new(cache_bytes),
            segment_max_seq: 0,
        }
    }
}

/// 引擎统计信息。
#[derive(Clone, Debug, Serialize)]
pub struct EngineStats {
    pub root: String,
    pub collections: Vec<String>,
    pub documents: usize,
    pub segments: usize,
    pub memtable_bytes: usize,
    pub memtable_limit: usize,
    pub wal_bytes: u64,
    pub wal_limit: usize,
    pub cache: CacheStats,
    pub last_lsn: u64,
    pub next_lsn: u64,
    pub wal_file: String,
    pub checkpoint_lsn: u64,
}

/// 按文档粒度的行锁，带等待超时和简单死锁检测。
struct RowLockState {
    owners: HashMap<(String, String), String>,
    tx_locks: HashMap<String, HashSet<(String, String)>>,
    waiting: HashMap<String, (String, String)>,
}

pub struct RowLockManager {
    inner: Mutex<RowLockState>,
    cond: Condvar,
}

impl Default for RowLockManager {
    fn default() -> Self {
        Self::new()
    }
}

impl RowLockManager {
    pub fn new() -> RowLockManager {
        RowLockManager {
            inner: Mutex::new(RowLockState {
                owners: HashMap::new(),
                tx_locks: HashMap::new(),
                waiting: HashMap::new(),
            }),
            cond: Condvar::new(),
        }
    }

    pub fn acquire(
        &self,
        token: &str,
        key: &(String, String),
        timeout: Duration,
    ) -> Result<(), EngineError> {
        let deadline = Instant::now() + timeout;
        let mut state = self.inner.lock();
        loop {
            match state.owners.get(key) {
                None => break,
                Some(owner) if owner == token => break,
                Some(_) => {}
            }
            state.waiting.insert(token.to_string(), key.clone());
            if would_deadlock(&state, token) {
                state.waiting.remove(token);
                return Err(EngineError::Deadlock(format!("检测到死锁：{key:?}")));
            }
            let now = Instant::now();
            if now >= deadline {
                state.waiting.remove(token);
                return Err(EngineError::Transaction(format!(
                    "行锁等待超时：{key:?}"
                )));
            }
            let remaining = deadline - now;
            self.cond.wait_for(&mut state, remaining);
        }
        state.owners.insert(key.clone(), token.to_string());
        state
            .tx_locks
            .entry(token.to_string())
            .or_default()
            .insert(key.clone());
        Ok(())
    }

    pub fn release(&self, token: &str) {
        let mut state = self.inner.lock();
        if let Some(keys) = state.tx_locks.remove(token) {
            for key in keys {
                if state.owners.get(&key).map(|owner| owner.as_str()) == Some(token) {
                    state.owners.remove(&key);
                }
            }
        }
        state.waiting.remove(token);
        drop(state);
        self.cond.notify_all();
    }
}

fn would_deadlock(state: &RowLockState, start: &str) -> bool {
    let mut seen: HashSet<String> = HashSet::new();
    let mut token = start.to_string();
    while let Some(key) = state.waiting.get(&token) {
        if !seen.insert(token.clone()) {
            return true;
        }
        match state.owners.get(key) {
            None => return false,
            Some(owner) => token = owner.clone(),
        }
    }
    false
}

/// 在线一致性快照的元数据（由 [`JsonEngine::backup_to`] 返回）。
#[derive(Clone, Debug, Default)]
pub struct EngineSnapshotInfo {
    pub last_lsn: u64,
    pub checkpoint_lsn: u64,
    pub next_lsn: u64,
    pub segments: usize,
    pub wal_file: String,
    pub documents: u64,
    /// 按 collection 统计的存活文档数，按集合名排序。
    pub collections: Vec<(String, u64)>,
}

/// JSONLite 存储引擎。
pub struct JsonEngine {
    root: PathBuf,
    config: EngineConfig,
    state: Mutex<State>,
    row_locks: RowLockManager,
    process_lock: Mutex<Option<ProcessLock>>,
    /// 寫隊列批次提交時暫時延後每筆 fsync，由批次結尾統一 `sync()`。
    defer_sync: AtomicBool,
}

impl JsonEngine {
    /// 設定是否延後 WAL fsync（僅供單寫隊列批次提交使用）。
    pub fn set_defer_sync(&self, defer: bool) {
        self.defer_sync.store(defer, Ordering::SeqCst);
    }
    /// 打开（或初始化）数据库目录。
    pub fn open(
        root: impl AsRef<Path>,
        config: EngineConfig,
    ) -> Result<JsonEngine, EngineError> {
        let config = config.normalized();
        let root = root.as_ref();
        std::fs::create_dir_all(root)?;
        let root = std::fs::canonicalize(root)?;
        std::fs::create_dir_all(root.join(SEGMENTS_DIR))?;
        std::fs::create_dir_all(root.join(WAL_DIR))?;

        let mut lock = ProcessLock::new(root.join(".lock"));
        lock.acquire()
            .map_err(|error| EngineError::Locked(format!("{}（{error}）", root.display())))?;

        let engine = JsonEngine {
            root,
            state: Mutex::new(State::new(config.cache_bytes)),
            config,
            row_locks: RowLockManager::new(),
            process_lock: Mutex::new(Some(lock)),
            defer_sync: AtomicBool::new(false),
        };
        if let Err(error) = engine.load() {
            engine.state.lock().closed = true;
            engine.release_process_lock();
            return Err(error);
        }
        Ok(engine)
    }

    /// 与 `open` 相同，使用默认配置。
    pub fn open_default(root: impl AsRef<Path>) -> Result<JsonEngine, EngineError> {
        JsonEngine::open(root, EngineConfig::default())
    }

    fn release_process_lock(&self) {
        if let Some(mut lock) = self.process_lock.lock().take() {
            lock.release();
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    // ------------------------------------------------------------ 打开/关闭

    fn rel_path(&self, relative: &str) -> Result<PathBuf, EngineError> {
        let candidate = Path::new(relative);
        if candidate.is_absolute() {
            return Err(EngineError::Corruption(format!(
                "manifest 中不能使用绝对路径：{relative}"
            )));
        }
        let mut path = self.root.clone();
        for component in candidate.components() {
            match component {
                Component::Normal(part) => path.push(part),
                Component::CurDir => {}
                _ => {
                    return Err(EngineError::Corruption(format!(
                        "manifest 路径越界：{relative}"
                    )))
                }
            }
        }
        Ok(path)
    }

    fn new_segment_name(&self, seq: u64) -> String {
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        format!("{SEGMENTS_DIR}/seg-{seq:020}-{}.jdb", &suffix[..12])
    }

    fn new_wal_name(&self, seq: u64) -> String {
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        format!("{WAL_DIR}/wal-{seq:020}-{}.wal", &suffix[..12])
    }

    fn load(&self) -> Result<(), EngineError> {
        let mut state = self.state.lock();
        let manifest_path = self.root.join(MANIFEST_FILE);
        if manifest_path.exists() {
            let raw = std::fs::read(&manifest_path)?;
            let manifest: Manifest = serde_json::from_slice(&raw).map_err(|error| {
                EngineError::Corruption(format!("manifest 无法读取：{error}"))
            })?;
            validate_manifest(&manifest)?;
            state.collections = manifest.collections.iter().cloned().collect();
            state.manifest = manifest;
        } else {
            if has_data_files(&self.root) {
                return Err(EngineError::Corruption(
                    "manifest.json 缺失，但 segments/wal 中已有数据；拒绝覆盖".into(),
                ));
            }
            self.initialize(&mut state)?;
        }

        self.load_segments(&mut state)?;
        self.recover_wal(&mut state)?;

        let wal_path = self.rel_path(&state.manifest.wal_file)?;
        if !wal_path.exists() {
            return Err(EngineError::Corruption(format!(
                "当前 WAL 文件不存在：{}",
                wal_path.display()
            )));
        }
        // 截掉崩溃留下的半条记录，避免新写入落在坏尾巴之后。
        if let Some(valid_end) = state.wal_valid_end {
            let size = std::fs::metadata(&wal_path)?.len();
            if valid_end > 0 && size > valid_end {
                let file = std::fs::OpenOptions::new().write(true).open(&wal_path)?;
                file.set_len(valid_end)?;
                file.sync_all()?;
            }
        }
        state.wal_path = Some(wal_path.clone());
        state.wal = Some(WALWriter::open(&wal_path)?);
        self.cleanup_orphans(&mut state);

        let wal_bytes = state.wal.as_ref().map(|wal| wal.bytes()).unwrap_or(0);
        if state.mem_bytes > self.config.memtable_bytes
            || wal_bytes > self.config.wal_bytes as u64
        {
            self.flush_memtable(&mut state)?;
        }
        Ok(())
    }

    fn initialize(&self, state: &mut State) -> Result<(), EngineError> {
        let wal_rel = self.new_wal_name(0);
        let wal_path = self.rel_path(&wal_rel)?;
        let mut writer = WALWriter::create(&wal_path)?;
        writer.close();
        state.manifest = Manifest {
            format: FORMAT_NAME.to_string(),
            version: FORMAT_VERSION,
            checkpoint_lsn: 0,
            next_lsn: 1,
            segments: Vec::new(),
            wal_file: wal_rel.clone(),
            collections: Vec::new(),
        };
        state.next_lsn = 1;
        if let Err(error) = self.write_manifest(state, Vec::new(), wal_rel, 0) {
            remove_if_exists(&wal_path);
            return Err(error);
        }
        Ok(())
    }

    /// 原子写入 manifest（键按字母序，与 Python `sort_keys=True` 一致）。
    fn write_manifest(
        &self,
        state: &mut State,
        segments: Vec<String>,
        wal_file: String,
        checkpoint_lsn: u64,
    ) -> Result<(), EngineError> {
        let next_lsn = state.manifest.next_lsn.max(state.next_lsn).max(1);
        let collections: BTreeSet<String> = state
            .collections
            .iter()
            .cloned()
            .chain(state.manifest.collections.iter().cloned())
            .collect();
        let manifest = Manifest {
            format: FORMAT_NAME.to_string(),
            version: FORMAT_VERSION,
            checkpoint_lsn,
            next_lsn,
            segments,
            wal_file,
            collections: collections.into_iter().collect(),
        };
        let mut map = serde_json::Map::new();
        map.insert("format".into(), serde_json::Value::String(manifest.format.clone()));
        map.insert(
            "version".into(),
            serde_json::Value::Number(manifest.version.into()),
        );
        map.insert(
            "checkpoint_lsn".into(),
            serde_json::Value::Number(manifest.checkpoint_lsn.into()),
        );
        map.insert(
            "next_lsn".into(),
            serde_json::Value::Number(manifest.next_lsn.into()),
        );
        map.insert(
            "segments".into(),
            serde_json::Value::Array(
                manifest
                    .segments
                    .iter()
                    .map(|item| serde_json::Value::String(item.clone()))
                    .collect(),
            ),
        );
        map.insert(
            "wal_file".into(),
            serde_json::Value::String(manifest.wal_file.clone()),
        );
        map.insert(
            "collections".into(),
            serde_json::Value::Array(
                manifest
                    .collections
                    .iter()
                    .map(|item| serde_json::Value::String(item.clone()))
                    .collect(),
            ),
        );
        let mut text = serde_json::to_string_pretty(&serde_json::Value::Object(map))
            .map_err(|error| EngineError::Internal(format!("manifest 序列化失败：{error}")))?;
        text.push('\n');
        atomic_write_text(&self.root.join(MANIFEST_FILE), &text)?;
        state.manifest = manifest;
        Ok(())
    }

    fn load_segments(&self, state: &mut State) -> Result<(), EngineError> {
        let mut latest: HashMap<(String, String), Location> = HashMap::new();
        let mut segments: HashMap<String, Arc<Segment>> = HashMap::new();
        for relative in state.manifest.segments.clone() {
            let path = self.rel_path(&relative)?;
            if !path.exists() {
                return Err(EngineError::Corruption(format!(
                    "Segment 文件不存在：{}",
                    path.display()
                )));
            }
            let segment = Arc::new(Segment::open(&path)?);
            for (key, entry) in segment.entries() {
                let replace = match latest.get(key) {
                    None => true,
                    Some(old) => entry.seq >= old.seq,
                };
                if replace {
                    latest.insert(
                        key.clone(),
                        Location {
                            seq: entry.seq,
                            segment: Some(relative.clone()),
                            offset: entry.offset,
                            length: entry.length,
                            flags: entry.flags,
                        },
                    );
                }
                state.segment_max_seq = state.segment_max_seq.max(entry.seq);
            }
            segments.insert(relative, segment);
        }
        state.segments = segments;
        state.latest = latest;
        rebuild_versions(state);
        Ok(())
    }

    fn recover_wal(&self, state: &mut State) -> Result<(), EngineError> {
        let path = self.rel_path(&state.manifest.wal_file)?;
        if !path.exists() {
            return Err(EngineError::Corruption(format!(
                "WAL 文件不存在：{}",
                path.display()
            )));
        }
        if std::fs::metadata(&path)?.len() < WAL_HEADER_SIZE as u64 {
            return Err(EngineError::Corruption(format!(
                "WAL 文件过短：{}",
                path.display()
            )));
        }
        let checkpoint = state.manifest.checkpoint_lsn;
        let (transactions, max_txid, valid_end) = read_wal(&path, checkpoint)?;
        state.wal_valid_end = Some(valid_end);
        for (txid, ops) in transactions {
            self.apply_wal_ops(state, txid, &ops)?;
        }
        state.last_seq = state.last_seq.max(checkpoint);
        state.next_lsn = state
            .next_lsn
            .max(max_txid + 1)
            .max(state.last_seq + 1)
            .max(state.segment_max_seq + 1)
            .max(1);
        Ok(())
    }

    fn apply_wal_ops(
        &self,
        state: &mut State,
        txid: u64,
        ops: &[WALOp],
    ) -> Result<(), EngineError> {
        for op in ops {
            let key = (op.collection.clone(), op.doc_id.clone());
            match op.kind {
                OP_PUT => {
                    let document = jsonb::loads(&op.data).map_err(|error| {
                        EngineError::Corruption(format!("WAL 中的 JSONB 损坏：{error}"))
                    })?;
                    if !document.is_object() {
                        return Err(EngineError::Corruption(
                            "WAL 中的文档顶层不是对象".into(),
                        ));
                    }
                    mem_put(state, txid, key, Some(document), false, None);
                }
                OP_DELETE => mem_put(state, txid, key, None, true, None),
                other => {
                    return Err(EngineError::Corruption(format!(
                        "未知 WAL 操作：{other}"
                    )))
                }
            }
        }
        state.last_seq = state.last_seq.max(txid);
        state.next_lsn = state.next_lsn.max(txid + 1);
        Ok(())
    }

    fn cleanup_orphans(&self, state: &mut State) {
        let active: HashSet<String> = state.manifest.segments.iter().cloned().collect();
        let segments_dir = self.root.join(SEGMENTS_DIR);
        if let Ok(entries) = std::fs::read_dir(&segments_dir) {
            for entry in entries.flatten() {
                if !entry.path().is_file() {
                    continue;
                }
                let relative = format!(
                    "{SEGMENTS_DIR}/{}",
                    entry.file_name().to_string_lossy()
                );
                if !active.contains(&relative) {
                    remove_if_exists(&entry.path());
                }
            }
        }
        let wal_dir = self.root.join(WAL_DIR);
        if let (Some(active_wal), Ok(entries)) = (state.wal_path.clone(), std::fs::read_dir(&wal_dir)) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file() && path != active_wal {
                    remove_if_exists(&path);
                }
            }
        }
    }

    // ------------------------------------------------------------ 校验/内存

    fn validate_collection(collection: &str) -> Result<(), EngineError> {
        let count = collection.chars().count();
        if count == 0 || count > 64 {
            return Err(EngineError::Validation(
                "collection 只能包含非空白字符，长度 1-64".into(),
            ));
        }
        if collection
            .chars()
            .any(|ch| ch.is_whitespace() || ch == '/' || ch == '\\' || ch == '\0')
        {
            return Err(EngineError::Validation(
                "collection 只能包含非空白字符，长度 1-64".into(),
            ));
        }
        Ok(())
    }

    fn validate_doc_id(doc_id: &str) -> Result<(), EngineError> {
        let count = doc_id.chars().count();
        if count == 0 || count > 512 || doc_id.contains('\0') {
            return Err(EngineError::Validation(
                "doc_id 长度必须为 1-512，且不能包含 NUL".into(),
            ));
        }
        Ok(())
    }

    fn prepare_document(&self, document: &Value) -> Result<(Value, Vec<u8>, usize), EngineError> {
        if !document.is_object() {
            return Err(EngineError::Validation("文档顶层必须是 JSON 对象".into()));
        }
        let payload = jsonb::dumps(document)
            .map_err(|error| EngineError::Validation(format!("文档不是合法 JSON：{error}")))?;
        if payload.len() > self.config.max_document_bytes {
            return Err(EngineError::Validation(format!(
                "文档 JSONB 大小 {} 超过上限 {}",
                payload.len(),
                self.config.max_document_bytes
            )));
        }
        let size = document.estimate_size();
        Ok((document.clone(), payload, size))
    }

    fn check_open(&self, state: &State) -> Result<(), EngineError> {
        if state.closed {
            return Err(EngineError::Closed("引擎已关闭".into()));
        }
        if state.failed {
            return Err(EngineError::Closed(
                "引擎处于失败状态，请重新打开数据库".into(),
            ));
        }
        Ok(())
    }

    // ------------------------------------------------------------ 读取

    fn read_doc_locked(
        &self,
        state: &mut State,
        key: &(String, String),
    ) -> Result<Option<Value>, EngineError> {
        let location = match state.latest.get(key).cloned() {
            Some(location) => location,
            None => return Ok(None),
        };
        if location.flags == FLAG_TOMBSTONE {
            return Ok(None);
        }
        if location.segment.is_none() {
            return Ok(state
                .mem
                .get(key)
                .and_then(|entry| if entry.tombstone { None } else { entry.document.clone() }));
        }
        self.read_location(state, key, &location)
    }

    fn read_location(
        &self,
        state: &mut State,
        key: &(String, String),
        location: &Location,
    ) -> Result<Option<Value>, EngineError> {
        let segment_name = match location.segment.clone() {
            Some(name) => name,
            None => return Ok(None),
        };
        let cache_key = (segment_name.clone(), location.offset, location.seq);
        if let Some(value) = state.cache.get(&cache_key) {
            return Ok(Some(value.clone()));
        }
        let segment = match state.segments.get(&segment_name) {
            Some(segment) => Arc::clone(segment),
            None => {
                return Err(EngineError::Corruption(format!(
                    "Segment 未加载：{segment_name}"
                )))
            }
        };
        let entry = SegmentEntry {
            offset: location.offset,
            length: location.length,
            seq: location.seq,
            flags: location.flags,
        };
        let data = segment.read_document(&key.0, &key.1, entry)?;
        let data = match data {
            Some(data) => data,
            None => return Ok(None),
        };
        let document = jsonb::loads(&data).map_err(|error| {
            EngineError::Corruption(format!("Segment 中 JSONB 损坏：{error}"))
        })?;
        if !document.is_object() {
            return Err(EngineError::Corruption(
                "Segment 中文档顶层不是对象".into(),
            ));
        }
        let size = document.estimate_size();
        state.cache.put(cache_key, document.clone(), size);
        Ok(Some(document))
    }

    fn read_doc_at(
        &self,
        state: &mut State,
        key: &(String, String),
        snapshot_seq: u64,
    ) -> Result<Option<Value>, EngineError> {
        let source = match state.versions.get(key) {
            Some(versions) => {
                let mut chosen: Option<&VersionSource> = None;
                for version in versions {
                    if version.seq <= snapshot_seq {
                        chosen = Some(&version.source);
                    } else {
                        break;
                    }
                }
                match chosen {
                    Some(source) => source.clone(),
                    None => return Ok(None),
                }
            }
            None => return Ok(None),
        };
        match source {
            VersionSource::Tombstone => Ok(None),
            VersionSource::Mem(value) => Ok(Some(value)),
            VersionSource::Seg(location) => {
                if location.segment.is_none() {
                    Ok(state.mem.get(key).and_then(|entry| {
                        if entry.tombstone {
                            None
                        } else {
                            entry.document.clone()
                        }
                    }))
                } else {
                    self.read_location(state, key, &location)
                }
            }
        }
    }

    /// 创建只读 MVCC 快照。
    pub fn snapshot(&self) -> Result<Snapshot<'_>, EngineError> {
        let mut state = self.state.lock();
        self.check_open(&state)?;
        state.active_snapshots += 1;
        let snapshot_seq = state.last_seq;
        Ok(Snapshot {
            engine: self,
            snapshot_seq,
            closed: false,
        })
    }

    fn close_snapshot(&self) {
        let mut state = self.state.lock();
        state.active_snapshots = state.active_snapshots.saturating_sub(1);
        trim_all_versions(&mut state);
    }

    /// 读取文档（最新已提交版本）。
    pub fn get(&self, collection: &str, doc_id: &str) -> Result<Option<Value>, EngineError> {
        Self::validate_collection(collection)?;
        Self::validate_doc_id(doc_id)?;
        let mut state = self.state.lock();
        self.check_open(&state)?;
        self.read_doc_locked(&mut state, &(collection.to_string(), doc_id.to_string()))
    }

    pub fn exists(&self, collection: &str, doc_id: &str) -> Result<bool, EngineError> {
        Self::validate_collection(collection)?;
        Self::validate_doc_id(doc_id)?;
        let state = self.state.lock();
        self.check_open(&state)?;
        match state.latest.get(&(collection.to_string(), doc_id.to_string())) {
            Some(location) => Ok(location.flags != FLAG_TOMBSTONE),
            None => Ok(false),
        }
    }

    /// 分页扫描集合，按 doc_id 排序以保证结果稳定。
    pub fn scan(
        &self,
        collection: &str,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<(String, Value)>, EngineError> {
        Self::validate_collection(collection)?;
        if limit > 10_000 {
            return Err(EngineError::Validation(
                "scan limit 不能超过 10000，避免一次加载过多文档".into(),
            ));
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut state = self.state.lock();
        self.check_open(&state)?;
        let mut keys: Vec<(String, String)> = state
            .latest
            .iter()
            .filter(|((coll, _), location)| {
                coll == collection && location.flags != FLAG_TOMBSTONE
            })
            .map(|(key, _)| key.clone())
            .collect();
        keys.sort();
        let mut result = Vec::with_capacity(limit.min(keys.len()));
        for key in keys.into_iter().skip(offset) {
            if result.len() >= limit {
                break;
            }
            if let Some(document) = self.read_doc_locked(&mut state, &key)? {
                result.push((key.1, document));
            }
        }
        Ok(result)
    }

    pub fn count(&self, collection: &str) -> Result<usize, EngineError> {
        Self::validate_collection(collection)?;
        let state = self.state.lock();
        self.check_open(&state)?;
        Ok(state
            .latest
            .iter()
            .filter(|((coll, _), location)| {
                coll == collection && location.flags != FLAG_TOMBSTONE
            })
            .count())
    }

    /// 集合当前版本：所有文档提交序号的最大值。
    pub fn collection_version(&self, collection: &str) -> Result<u64, EngineError> {
        Self::validate_collection(collection)?;
        let state = self.state.lock();
        self.check_open(&state)?;
        Ok(state
            .latest
            .iter()
            .filter(|((coll, _), _)| coll == collection)
            .map(|(_, location)| location.seq)
            .max()
            .unwrap_or(0))
    }

    /// 集合元数据摘要（blake2b-128），用于判断索引快照是否过期。
    pub fn collection_digest(&self, collection: &str) -> Result<String, EngineError> {
        use blake2::digest::{Update, VariableOutput};
        use blake2::Blake2bVar;

        Self::validate_collection(collection)?;
        let state = self.state.lock();
        self.check_open(&state)?;
        let mut keys: Vec<&(String, String)> = state
            .latest
            .keys()
            .filter(|(coll, _)| coll == collection)
            .collect();
        keys.sort();
        let mut hasher = Blake2bVar::new(16)
            .map_err(|error| EngineError::Internal(format!("blake2 初始化失败：{error}")))?;
        for key in keys {
            let location = &state.latest[key];
            hasher.update(key.1.as_bytes());
            hasher.update(b"\0");
            hasher.update(location.seq.to_string().as_bytes());
            hasher.update(b"\0");
            hasher.update(location.flags.to_string().as_bytes());
            hasher.update(b"\n");
        }
        let mut out = [0u8; 16];
        hasher
            .finalize_variable(&mut out)
            .map_err(|_| EngineError::Internal("blake2 摘要失败".into()))?;
        Ok(out.iter().map(|byte| format!("{byte:02x}")).collect())
    }

    /// 只返回集合中的文档 ID，不解码正文。
    pub fn doc_ids(&self, collection: &str) -> Result<Vec<String>, EngineError> {
        Self::validate_collection(collection)?;
        let state = self.state.lock();
        self.check_open(&state)?;
        let mut ids: Vec<String> = state
            .latest
            .iter()
            .filter(|((coll, _), location)| {
                coll == collection && location.flags != FLAG_TOMBSTONE
            })
            .map(|(key, _)| key.1.clone())
            .collect();
        ids.sort();
        Ok(ids)
    }

    /// 遍历集合全部文档（按 doc_id 排序）。
    pub fn scan_all(&self, collection: &str) -> Result<Vec<(String, Value)>, EngineError> {
        Self::validate_collection(collection)?;
        let mut state = self.state.lock();
        self.check_open(&state)?;
        let mut keys: Vec<(String, String)> = state
            .latest
            .iter()
            .filter(|((coll, _), location)| {
                coll == collection && location.flags != FLAG_TOMBSTONE
            })
            .map(|(key, _)| key.clone())
            .collect();
        keys.sort();
        let mut result = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(document) = self.read_doc_locked(&mut state, &key)? {
                result.push((key.1, document));
            }
        }
        Ok(result)
    }

    // ------------------------------------------------------------ 写入

    /// 单文档写入并返回写入后的文档。
    pub fn put(
        &self,
        collection: &str,
        doc_id: &str,
        document: Value,
    ) -> Result<Value, EngineError> {
        let mut transaction = self.begin()?;
        transaction.put(collection, doc_id, document)?;
        let result = transaction.get(collection, doc_id)?;
        transaction.commit()?;
        Ok(result.unwrap_or(Value::Null))
    }

    /// 删除文档，返回删除前是否存在。
    pub fn delete(&self, collection: &str, doc_id: &str) -> Result<bool, EngineError> {
        let mut transaction = self.begin()?;
        let existed = transaction.exists(collection, doc_id)?;
        if existed {
            transaction.delete(collection, doc_id)?;
        }
        transaction.commit()?;
        Ok(existed)
    }

    /// 开始事务（持有快照，未提交则丢弃）。
    pub fn begin(&self) -> Result<Transaction<'_>, EngineError> {
        let mut state = self.state.lock();
        self.check_open(&state)?;
        let snapshot_seq = state.last_seq;
        state.active_snapshots += 1;
        drop(state);
        Ok(Transaction {
            engine: self,
            ops: Vec::new(),
            op_index: HashMap::new(),
            closed: false,
            acquired: true,
            token: uuid::Uuid::new_v4().simple().to_string(),
            snapshot_seq,
            snapshot_open: true,
        })
    }

    /// `begin` 的别名，便于与 Python API 对应。
    pub fn transaction(&self) -> Result<Transaction<'_>, EngineError> {
        self.begin()
    }

    // ------------------------------------------------------------ Flush/恢复

    fn maybe_flush(&self) -> Result<(), EngineError> {
        let mut state = self.state.lock();
        self.check_open(&state)?;
        let wal_bytes = state.wal.as_ref().map(|wal| wal.bytes()).unwrap_or(0);
        if state.mem_bytes > self.config.memtable_bytes
            || wal_bytes > self.config.wal_bytes as u64
        {
            self.flush_memtable(&mut state)?;
        }
        Ok(())
    }

    fn flush_memtable(&self, state: &mut State) -> Result<usize, EngineError> {
        if state.mem.is_empty() {
            return Ok(0);
        }
        let segment_rel = self.new_segment_name(state.last_seq);
        let segment_path = self.rel_path(&segment_rel)?;
        let temp_path = segment_path.with_file_name(format!(
            "{}.tmp",
            segment_path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("segment")
        ));
        let mut writer = SegmentWriter::create(&temp_path, &segment_path)?;

        let mut keys: Vec<(String, String)> = state.mem.keys().cloned().collect();
        keys.sort();
        let write_result: Result<(), EngineError> = (|| {
            for key in &keys {
                let entry = match state.mem.get(key) {
                    Some(entry) => entry,
                    None => continue,
                };
                if entry.tombstone {
                    writer.add(&key.0, &key.1, entry.seq, FLAG_TOMBSTONE, &[])?;
                } else {
                    let document = entry.document.as_ref().ok_or_else(|| {
                        EngineError::Internal("MemTable 中的文档缺失".into())
                    })?;
                    let payload = jsonb::dumps(document)?;
                    writer.add(&key.0, &key.1, entry.seq, FLAG_PUT, &payload)?;
                }
            }
            Ok(())
        })();
        if let Err(error) = write_result {
            writer.abort();
            remove_if_exists(&segment_path);
            return Err(error);
        }
        let entries = match writer.finish() {
            Ok(entries) => entries,
            Err(error) => {
                remove_if_exists(&segment_path);
                return Err(error);
            }
        };

        let checkpoint = state.last_seq.max(state.segment_max_seq);
        let new_wal_rel = self.new_wal_name(checkpoint);
        let new_wal_path = self.rel_path(&new_wal_rel)?;
        let new_wal = match WALWriter::create(&new_wal_path) {
            Ok(wal) => wal,
            Err(error) => {
                remove_if_exists(&segment_path);
                return Err(error);
            }
        };
        let old_wal_rel = state.manifest.wal_file.clone();
        let mut segments = state.manifest.segments.clone();
        segments.push(segment_rel.clone());
        if let Err(error) = self.write_manifest(
            state,
            segments,
            new_wal_rel.clone(),
            checkpoint,
        ) {
            let mut wal = new_wal;
            wal.close();
            remove_if_exists(&new_wal_path);
            remove_if_exists(&segment_path);
            return Err(error);
        }

        let segment = match Segment::open(&segment_path) {
            Ok(segment) => Arc::new(segment),
            Err(error) => {
                // manifest 已指向新 Segment，标记失败交给重启恢复。
                let mut wal = new_wal;
                wal.close();
                state.failed = true;
                return Err(error);
            }
        };
        state.segments.insert(segment_rel.clone(), segment);
        for (key, entry) in &entries {
            state.latest.insert(
                key.clone(),
                Location {
                    seq: entry.seq,
                    segment: Some(segment_rel.clone()),
                    offset: entry.offset,
                    length: entry.length,
                    flags: entry.flags,
                },
            );
        }
        let old_wal = state.wal.take();
        state.wal = Some(new_wal);
        if let Some(mut wal) = old_wal {
            wal.close();
        }
        if let Ok(old_path) = self.rel_path(&old_wal_rel) {
            remove_if_exists(&old_path);
        }
        state.wal_path = Some(new_wal_path);
        state.mem.clear();
        state.mem_bytes = 0;
        if state.active_snapshots == 0 {
            rebuild_versions(state);
        }
        state.segment_max_seq = state.segment_max_seq.max(checkpoint);
        let written = entries.len();
        self.maybe_compact(state)?;
        Ok(written)
    }

    fn maybe_compact(&self, state: &mut State) -> Result<(), EngineError> {
        if state.active_snapshots > 0 {
            return Ok(());
        }
        if self.config.compact_segments > 0
            && state.segments.len() >= self.config.compact_segments
        {
            self.compact_segments(state)?;
        }
        Ok(())
    }

    fn compact_segments(&self, state: &mut State) -> Result<usize, EngineError> {
        if state.active_snapshots > 0 {
            return Err(EngineError::Transaction(
                "存在活动快照，暂时不能 compaction".into(),
            ));
        }
        if state.segments.len() <= 1 {
            return Ok(0);
        }
        if !state.mem.is_empty() {
            return Err(EngineError::Internal(
                "compact 前必须先把 MemTable 刷盘".into(),
            ));
        }
        let segment_rel = self.new_segment_name(state.last_seq);
        let segment_path = self.rel_path(&segment_rel)?;
        let temp_path = segment_path.with_file_name(format!(
            "{}.tmp",
            segment_path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("segment")
        ));
        let mut writer = SegmentWriter::create(&temp_path, &segment_path)?;

        let mut keys: Vec<(String, String)> = state.latest.keys().cloned().collect();
        keys.sort();
        for key in &keys {
            let location = match state.latest.get(key) {
                Some(location) => location.clone(),
                None => continue,
            };
            if location.flags == FLAG_TOMBSTONE {
                continue;
            }
            if location.segment.is_none() {
                writer.abort();
                remove_if_exists(&segment_path);
                return Err(EngineError::Internal("compact 时发现未刷盘的文档".into()));
            }
            let document = match self.read_doc_locked(state, key) {
                Ok(Some(document)) => document,
                Ok(None) => {
                    writer.abort();
                    remove_if_exists(&segment_path);
                    return Err(EngineError::Corruption(format!(
                        "compact 时发现非 tombstone 文档缺失：{key:?}"
                    )));
                }
                Err(error) => {
                    writer.abort();
                    remove_if_exists(&segment_path);
                    return Err(error);
                }
            };
            let payload = match jsonb::dumps(&document) {
                Ok(payload) => payload,
                Err(error) => {
                    writer.abort();
                    remove_if_exists(&segment_path);
                    return Err(error.into());
                }
            };
            if let Err(error) = writer.add(&key.0, &key.1, location.seq, FLAG_PUT, &payload) {
                writer.abort();
                remove_if_exists(&segment_path);
                return Err(error);
            }
        }
        let entries = match writer.finish() {
            Ok(entries) => entries,
            Err(error) => {
                remove_if_exists(&segment_path);
                return Err(error);
            }
        };
        let old_segments = std::mem::take(&mut state.segments);
        if let Err(error) = self.write_manifest(
            state,
            vec![segment_rel.clone()],
            state.manifest.wal_file.clone(),
            state.manifest.checkpoint_lsn,
        ) {
            state.segments = old_segments;
            remove_if_exists(&segment_path);
            return Err(error);
        }
        let new_segment = match Segment::open(&segment_path) {
            Ok(segment) => Arc::new(segment),
            Err(error) => {
                state.failed = true;
                state.segments = old_segments;
                return Err(error);
            }
        };
        state.segments = HashMap::from([(segment_rel.clone(), new_segment)]);
        state.latest = entries
            .iter()
            .map(|(key, entry)| {
                (
                    key.clone(),
                    Location {
                        seq: entry.seq,
                        segment: Some(segment_rel.clone()),
                        offset: entry.offset,
                        length: entry.length,
                        flags: entry.flags,
                    },
                )
            })
            .collect();
        rebuild_versions(state);
        state.cache.clear();
        for relative in old_segments.keys() {
            if let Ok(path) = self.rel_path(relative) {
                remove_if_exists(&path);
            }
        }
        Ok(entries.len())
    }

    /// 手动 compaction：先刷 MemTable 再合并 Segment。
    pub fn compact(&self) -> Result<usize, EngineError> {
        let mut state = self.state.lock();
        self.check_open(&state)?;
        if !state.mem.is_empty() {
            self.flush_memtable(&mut state)?;
        }
        self.compact_segments(&mut state)
    }

    /// 手动刷写 MemTable。
    pub fn flush(&self) -> Result<usize, EngineError> {
        let mut state = self.state.lock();
        self.check_open(&state)?;
        self.flush_memtable(&mut state)
    }

    /// 强制 WAL 刷盘。
    pub fn sync(&self) -> Result<(), EngineError> {
        let mut state = self.state.lock();
        self.check_open(&state)?;
        if let Some(wal) = state.wal.as_mut() {
            wal.sync()?;
        }
        Ok(())
    }

    /// 关闭引擎；`flush=true` 时先把 MemTable 落盘。
    pub fn shutdown(&self, flush: bool) -> Result<(), EngineError> {
        let mut state = self.state.lock();
        if state.closed {
            return Ok(());
        }
        let mut error: Option<EngineError> = None;
        if flush && !state.mem.is_empty() && !state.failed {
            if let Err(flush_error) = self.flush_memtable(&mut state) {
                error = Some(flush_error);
            }
        }
        if let Some(wal) = state.wal.as_mut() {
            wal.close();
        }
        state.wal = None;
        state.segments.clear();
        state.cache.clear();
        state.closed = true;
        drop(state);
        self.release_process_lock();
        match error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// 关闭引擎（默认刷盘）。
    pub fn close(&self) -> Result<(), EngineError> {
        self.shutdown(true)
    }

    /// 在线一致性快照：在引擎状态锁内同步 WAL，再复制 manifest、所有被引用
    /// 的 Segment 与当前 WAL 到 `target`。复制期间不会发生提交 / 刷盘 /
    /// compaction，因此磁盘文件对应同一个已提交状态；恢复时重放该 WAL 即可。
    ///
    /// `target` 必须是不存在的空目录。blob 等存储层文件由上层
    /// [`JsonEngineStore::online_backup_to`](crate::store::JsonEngineStore::online_backup_to)
    /// 在同一维护窗口内补齐。
    pub fn backup_to(&self, target: &Path) -> Result<EngineSnapshotInfo, EngineError> {
        let mut state = self.state.lock();
        self.check_open(&state)?;
        if let Some(wal) = state.wal.as_mut() {
            wal.sync()?;
        }
        if target.exists() {
            return Err(EngineError::Validation(format!(
                "备份临时目录已存在：{}",
                target.display()
            )));
        }
        std::fs::create_dir_all(target)?;

        let manifest_path = self.root.join(MANIFEST_FILE);
        copy_file_synced(&manifest_path, &target.join(MANIFEST_FILE))?;
        let mut segments = 0usize;
        for relative in state.manifest.segments.clone() {
            let source = self.rel_path(&relative)?;
            let destination = target.join(&relative);
            // Segment 一經寫入即不可變：同檔案系統用硬連結，避免在引擎鎖內複製大文件
            link_or_copy_file(&source, &destination)?;
            segments += 1;
        }
        let wal_rel = state.manifest.wal_file.clone();
        let wal_source = self.rel_path(&wal_rel)?;
        copy_file_synced(&wal_source, &target.join(&wal_rel))?;

        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        let mut documents = 0u64;
        for ((collection, _), location) in &state.latest {
            if location.flags == FLAG_TOMBSTONE {
                continue;
            }
            documents += 1;
            *counts.entry(collection.clone()).or_insert(0) += 1;
        }
        fsync_dir(target);
        Ok(EngineSnapshotInfo {
            last_lsn: state.last_seq,
            checkpoint_lsn: state.manifest.checkpoint_lsn,
            next_lsn: state.manifest.next_lsn.max(state.next_lsn),
            segments,
            wal_file: wal_rel,
            documents,
            collections: counts.into_iter().collect(),
        })
    }

    // ------------------------------------------------------------ 元数据/统计

    pub fn create_collection(&self, collection: &str) -> Result<(), EngineError> {
        Self::validate_collection(collection)?;
        let mut state = self.state.lock();
        self.check_open(&state)?;
        if state.collections.contains(collection) {
            return Ok(());
        }
        state.collections.insert(collection.to_string());
        let segments = state.manifest.segments.clone();
        let wal_file = state.manifest.wal_file.clone();
        let checkpoint = state.manifest.checkpoint_lsn;
        self.write_manifest(&mut state, segments, wal_file, checkpoint)
    }

    pub fn list_collections(&self) -> Result<Vec<String>, EngineError> {
        let state = self.state.lock();
        self.check_open(&state)?;
        let mut names: BTreeSet<String> = state.collections.clone();
        for (collection, _) in state.latest.keys() {
            names.insert(collection.clone());
        }
        Ok(names.into_iter().collect())
    }

    pub fn cache_stats(&self) -> CacheStats {
        self.state.lock().cache.stats()
    }

    pub fn clear_cache(&self) {
        self.state.lock().cache.clear();
    }

    pub fn stats(&self) -> Result<EngineStats, EngineError> {
        let state = self.state.lock();
        self.check_open(&state)?;
        let documents = state
            .latest
            .values()
            .filter(|location| location.flags != FLAG_TOMBSTONE)
            .count();
        let mut names: BTreeSet<String> = state.collections.clone();
        for (collection, _) in state.latest.keys() {
            names.insert(collection.clone());
        }
        Ok(EngineStats {
            root: self.root.display().to_string(),
            collections: names.into_iter().collect(),
            documents,
            segments: state.segments.len(),
            memtable_bytes: state.mem_bytes,
            memtable_limit: self.config.memtable_bytes,
            wal_bytes: state.wal.as_ref().map(|wal| wal.bytes()).unwrap_or(0),
            wal_limit: self.config.wal_bytes,
            cache: state.cache.stats(),
            last_lsn: state.last_seq,
            next_lsn: state.next_lsn,
            wal_file: state.manifest.wal_file.clone(),
            checkpoint_lsn: state.manifest.checkpoint_lsn,
        })
    }
}

impl Drop for JsonEngine {
    fn drop(&mut self) {
        if let Err(error) = self.shutdown(true) {
            eprintln!("关闭 JSONLite 引擎时出错：{error}");
        }
    }
}

/// 只读 MVCC 快照；生命周期内始终看到 `snapshot_seq` 之前的数据。
pub struct Snapshot<'a> {
    engine: &'a JsonEngine,
    snapshot_seq: u64,
    closed: bool,
}

impl<'a> Snapshot<'a> {
    pub fn snapshot_seq(&self) -> u64 {
        self.snapshot_seq
    }

    pub fn get(&self, collection: &str, doc_id: &str) -> Result<Option<Value>, EngineError> {
        if self.closed {
            return Err(EngineError::Closed("快照已关闭".into()));
        }
        JsonEngine::validate_collection(collection)?;
        JsonEngine::validate_doc_id(doc_id)?;
        let mut state = self.engine.state.lock();
        self.engine.check_open(&state)?;
        self.engine.read_doc_at(
            &mut state,
            &(collection.to_string(), doc_id.to_string()),
            self.snapshot_seq,
        )
    }

    pub fn close(&mut self) {
        if !self.closed {
            self.closed = true;
            self.engine.close_snapshot();
        }
    }
}

impl<'a> Drop for Snapshot<'a> {
    fn drop(&mut self) {
        self.close();
    }
}

/// 多文档事务。
///
/// 未显式 `commit` 时在 Drop 中回滚，与 Python 的上下文管理器语义一致。
pub struct Transaction<'a> {
    engine: &'a JsonEngine,
    ops: Vec<StagedOp>,
    op_index: HashMap<(String, String), usize>,
    closed: bool,
    acquired: bool,
    token: String,
    snapshot_seq: u64,
    snapshot_open: bool,
}

impl<'a> Transaction<'a> {
    pub fn snapshot_seq(&self) -> u64 {
        self.snapshot_seq
    }

    fn ensure_active(&self) -> Result<(), EngineError> {
        if self.closed {
            return Err(EngineError::Transaction("事务已结束".into()));
        }
        if !self.acquired {
            return Err(EngineError::Transaction(
                "事务尚未开始，请调用 engine.begin()".into(),
            ));
        }
        Ok(())
    }

    pub fn put(
        &mut self,
        collection: &str,
        doc_id: &str,
        document: Value,
    ) -> Result<(), EngineError> {
        self.ensure_active()?;
        JsonEngine::validate_collection(collection)?;
        JsonEngine::validate_doc_id(doc_id)?;
        let (value, payload, size) = self.engine.prepare_document(&document)?;
        let key = (collection.to_string(), doc_id.to_string());
        let op = StagedOp {
            kind: OP_PUT,
            collection: key.0.clone(),
            doc_id: key.1.clone(),
            payload,
            document: Some(value),
            size,
        };
        self.push_op(key, op);
        Ok(())
    }

    pub fn delete(&mut self, collection: &str, doc_id: &str) -> Result<(), EngineError> {
        self.ensure_active()?;
        JsonEngine::validate_collection(collection)?;
        JsonEngine::validate_doc_id(doc_id)?;
        let key = (collection.to_string(), doc_id.to_string());
        let op = StagedOp {
            kind: OP_DELETE,
            collection: key.0.clone(),
            doc_id: key.1.clone(),
            payload: Vec::new(),
            document: None,
            size: 0,
        };
        self.push_op(key, op);
        Ok(())
    }

    fn push_op(&mut self, key: (String, String), op: StagedOp) {
        if let Some(index) = self.op_index.get(&key).copied() {
            self.ops[index] = op;
        } else {
            self.op_index.insert(key, self.ops.len());
            self.ops.push(op);
        }
    }

    pub fn get(&self, collection: &str, doc_id: &str) -> Result<Option<Value>, EngineError> {
        self.ensure_active()?;
        JsonEngine::validate_collection(collection)?;
        JsonEngine::validate_doc_id(doc_id)?;
        let key = (collection.to_string(), doc_id.to_string());
        if let Some(index) = self.op_index.get(&key).copied() {
            let op = &self.ops[index];
            return Ok(if op.kind == OP_DELETE {
                None
            } else {
                op.document.clone()
            });
        }
        let mut state = self.engine.state.lock();
        self.engine.check_open(&state)?;
        self.engine
            .read_doc_at(&mut state, &key, self.snapshot_seq)
    }

    pub fn exists(&self, collection: &str, doc_id: &str) -> Result<bool, EngineError> {
        Ok(self.get(collection, doc_id)?.is_some())
    }

    /// 申请文档级行锁（提交/回滚时自动释放）。
    pub fn lock_row(
        &self,
        collection: &str,
        doc_id: &str,
        timeout: Duration,
    ) -> Result<(), EngineError> {
        self.ensure_active()?;
        JsonEngine::validate_collection(collection)?;
        JsonEngine::validate_doc_id(doc_id)?;
        self.engine
            .row_locks
            .acquire(&self.token, &(collection.to_string(), doc_id.to_string()), timeout)
    }

    /// 提交事务；冲突或 IO 失败时返回错误并已回滚。
    pub fn commit(mut self) -> Result<(), EngineError> {
        self.finish(true)
    }

    /// 回滚事务。
    pub fn rollback(mut self) -> Result<(), EngineError> {
        self.finish(false)
    }

    fn commit_locked(&self, state: &mut State) -> Result<(), EngineError> {
        self.engine.check_open(state)?;
        for op in &self.ops {
            let key = (op.collection.clone(), op.doc_id.clone());
            if let Some(latest) = state.latest.get(&key) {
                if latest.seq > self.snapshot_seq {
                    return Err(EngineError::Conflict(format!(
                        "写冲突：{key:?} 在事务开始后被修改"
                    )));
                }
            }
        }
        let txid = state.next_lsn;
        state.next_lsn = txid + 1;
        let wal_ops: Vec<WALOp> = self
            .ops
            .iter()
            .map(|op| WALOp {
                kind: op.kind,
                collection: op.collection.clone(),
                doc_id: op.doc_id.clone(),
                data: op.payload.clone(),
            })
            .collect();
        let sync = self.engine.config.sync_writes && !self.engine.defer_sync.load(Ordering::SeqCst);
        match state.wal.as_mut() {
            Some(wal) => {
                if let Err(error) = wal.append_transaction(txid, &wal_ops, sync) {
                    // WAL 可能留下半条记录，后续写入不能继续追加。
                    state.failed = true;
                    return Err(error);
                }
            }
            None => {
                state.failed = true;
                return Err(EngineError::Closed("WAL 未打开".into()));
            }
        }
        apply_commit(state, txid, &self.ops);
        Ok(())
    }

    fn finish(&mut self, commit: bool) -> Result<(), EngineError> {
        if self.closed {
            return Ok(());
        }
        let mut error: Option<EngineError> = None;
        let mut committed = false;
        let touched: Vec<(String, String)> = self
            .ops
            .iter()
            .map(|op| (op.collection.clone(), op.doc_id.clone()))
            .collect();
        if commit && !self.ops.is_empty() {
            let mut state = self.engine.state.lock();
            match self.commit_locked(&mut state) {
                Ok(()) => committed = true,
                Err(commit_error) => error = Some(commit_error),
            }
        }
        {
            let mut state = self.engine.state.lock();
            if self.snapshot_open {
                self.snapshot_open = false;
                state.active_snapshots = state.active_snapshots.saturating_sub(1);
                // 只收敛本次写过键的版本链，避免每次提交都全表重建（O(n²)）
                if state.active_snapshots == 0 {
                    for key in &touched {
                        trim_key_versions(&mut state, key);
                    }
                }
            }
        }
        self.engine.row_locks.release(&self.token);
        self.ops.clear();
        self.op_index.clear();
        self.closed = true;
        if committed {
            if let Err(flush_error) = self.engine.maybe_flush() {
                if error.is_none() {
                    error = Some(flush_error);
                }
            }
        }
        match error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl<'a> Drop for Transaction<'a> {
    fn drop(&mut self) {
        let _ = self.finish(false);
    }
}

fn mem_put(
    state: &mut State,
    txid: u64,
    key: (String, String),
    document: Option<Value>,
    tombstone: bool,
    size: Option<usize>,
) {
    if let Some(old) = state.mem.remove(&key) {
        state.mem_bytes = state.mem_bytes.saturating_sub(old.size);
    }
    let (entry, version_source, flags) = if tombstone {
        (
            MemEntry {
                seq: txid,
                document: None,
                tombstone: true,
                size: 0,
            },
            VersionSource::Tombstone,
            FLAG_TOMBSTONE,
        )
    } else {
        let value = document.unwrap_or(Value::Null);
        let entry_size = size.unwrap_or_else(|| value.estimate_size());
        (
            MemEntry {
                seq: txid,
                document: Some(value.clone()),
                tombstone: false,
                size: entry_size,
            },
            VersionSource::Mem(value),
            FLAG_PUT,
        )
    };
    state.mem_bytes += entry.size;
    state.mem.insert(key.clone(), entry);
    state.latest.insert(
        key.clone(),
        Location {
            seq: txid,
            segment: None,
            offset: 0,
            length: 0,
            flags,
        },
    );
    state
        .versions
        .entry(key.clone())
        .or_default()
        .push(Version {
            seq: txid,
            source: version_source,
        });
    state.collections.insert(key.0);
}

fn apply_commit(state: &mut State, txid: u64, ops: &[StagedOp]) {
    for op in ops {
        let key = (op.collection.clone(), op.doc_id.clone());
        if op.kind == OP_PUT {
            mem_put(
                state,
                txid,
                key,
                op.document.clone(),
                false,
                Some(op.size),
            );
        } else {
            mem_put(state, txid, key, None, true, None);
        }
    }
    state.last_seq = state.last_seq.max(txid);
    state.next_lsn = state.next_lsn.max(txid + 1);
}

/// 由 `latest` 重建版本链（启动、刷盘、compaction 后使用，此时文档都在 Segment 中）。
fn rebuild_versions(state: &mut State) {
    let mut versions: HashMap<(String, String), Vec<Version>> = HashMap::new();
    for (key, location) in &state.latest {
        let source = if location.flags == FLAG_TOMBSTONE {
            VersionSource::Tombstone
        } else if location.segment.is_none() {
            match state.mem.get(key) {
                Some(entry) if !entry.tombstone => match entry.document.clone() {
                    Some(document) => VersionSource::Mem(document),
                    None => continue,
                },
                _ => continue,
            }
        } else {
            VersionSource::Seg(location.clone())
        };
        versions.insert(
            key.clone(),
            vec![Version {
                seq: location.seq,
                source,
            }],
        );
    }
    state.versions = versions;
}

fn trim_key_versions(state: &mut State, key: &(String, String)) {
    let Some(location) = state.latest.get(key) else {
        state.versions.remove(key);
        return;
    };
    let latest_seq = location.seq;
    let tombstone = location.flags == FLAG_TOMBSTONE;
    if let Some(versions) = state.versions.get_mut(key) {
        if versions.len() > 1 {
            versions.retain(|version| version.seq == latest_seq);
        }
        if versions.is_empty() {
            state.versions.remove(key);
            return;
        }
    }
    if tombstone {
        state.versions.remove(key);
    }
}

/// 没有活动快照时，把所有键的版本链收敛到最新一版（不复制文档）。
fn trim_all_versions(state: &mut State) {
    if state.active_snapshots != 0 {
        return;
    }
    let keys: Vec<(String, String)> = state.versions.keys().cloned().collect();
    for key in keys {
        trim_key_versions(state, &key);
    }
}

fn has_data_files(root: &Path) -> bool {
    for directory in [SEGMENTS_DIR, WAL_DIR] {
        if let Ok(entries) = std::fs::read_dir(root.join(directory)) {
            if entries.flatten().any(|entry| entry.path().is_file()) {
                return true;
            }
        }
    }
    false
}

fn validate_manifest(manifest: &Manifest) -> Result<(), EngineError> {
    if manifest.format != FORMAT_NAME {
        return Err(EngineError::Corruption(format!(
            "不支持的 manifest 格式：{:?}",
            manifest.format
        )));
    }
    if manifest.version != FORMAT_VERSION {
        return Err(EngineError::Corruption(format!(
            "不支持的 manifest 版本：{}",
            manifest.version
        )));
    }
    if manifest.wal_file.is_empty() {
        return Err(EngineError::Corruption(
            "manifest.wal_file 必须是非空字符串".into(),
        ));
    }
    Ok(())
}

/// 供维护工具使用：写入一行 JSON 到指定写入器。
pub fn write_json_line<W: Write>(writer: &mut W, value: &Value) -> std::io::Result<()> {
    let text = serde_json::to_string(&value.to_json())
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::Other, error))?;
    writeln!(writer, "{text}")
}
