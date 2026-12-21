//! 内建自动备份：定时对在线数据库做一致性快照、原子发布、保留策略与状态查询。
//!
//! 备份是引擎能力而不是外部 tar：
//! - 快照在引擎状态锁内复制 `manifest.json`、被引用 Segment 与当前 WAL，
//!   并在同一维护窗口内复制 `blobs/`（索引快照与 FTS 索引是可重建派生数据，不复制）；
//! - 快照先写入 `.backup-tmp-*` 临时目录，完成落盘与元数据写入后整目录原子改名
//!   为 `backup-YYYYmmdd-HHMMSS`，因此目录里看到的备份一定是完整快照；
//! - 保留最近 `keep` 份，超出后删除最旧备份；
//! - 状态通过无头 HTTP 协议 `/api/backup/*` 暴露，响应头预留协议版本。

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use chrono::{Local, SecondsFormat};
use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::errors::EngineError;
use crate::files::{atomic_write_text, fsync_dir};
use crate::maintenance;
use crate::protocol::{
    PROTOCOL_HEADER, PROTOCOL_HEADER_VALUE, PROTOCOL_NAME, PROTOCOL_VERSION,
    PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION_HEADER_VALUE,
};
use crate::store::JsonEngineStore;
use crate::value::Value;

/// 正式备份目录名前缀。
pub const BACKUP_PREFIX: &str = "backup-";
/// 备份中写入的元数据文件名。
pub const BACKUP_METADATA_FILE: &str = "backup-manifest.json";
/// 备份内元数据格式版本。
pub const BACKUP_FORMAT_VERSION: u32 = 1;
const TEMP_PREFIX: &str = ".backup-tmp-";
const VERIFY_PREFIX: &str = ".backup-verify-";

/// 自动备份配置。
#[derive(Clone, Debug)]
pub struct BackupConfig {
    /// 备份根目录（必须在数据目录之外）。
    pub dir: PathBuf,
    /// 定时快照间隔（秒）。
    pub interval_secs: u64,
    /// 保留最近多少份备份（至少 1）。
    pub keep: usize,
}

impl BackupConfig {
    pub fn new(dir: impl Into<PathBuf>, interval_secs: u64, keep: usize) -> Result<Self, EngineError> {
        if interval_secs == 0 {
            return Err(EngineError::Validation(
                "备份间隔必须大于 0 秒".into(),
            ));
        }
        if keep == 0 {
            return Err(EngineError::Validation(
                "备份保留数量至少为 1".into(),
            ));
        }
        Ok(BackupConfig {
            dir: dir.into(),
            interval_secs,
            keep,
        })
    }
}

/// 备份目录中的元数据（`backup-manifest.json`）。
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct BackupMetadata {
    pub format: u32,
    pub protocol: String,
    pub protocol_version: String,
    pub name: String,
    pub created_at: String,
    pub duration_ms: u64,
    pub last_lsn: u64,
    pub checkpoint_lsn: u64,
    pub next_lsn: u64,
    pub documents: u64,
    pub collections: std::collections::BTreeMap<String, u64>,
    pub segments: usize,
    pub wal_file: String,
    pub blob_files: u64,
    pub blob_bytes: u64,
    pub size_bytes: u64,
    pub file_count: u64,
    pub engine_version: String,
    pub auto: bool,
    pub trigger: String,
}

/// 对外状态与列表使用的备份记录。
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupRecord {
    pub name: String,
    pub path: String,
    pub created_at: String,
    pub duration_ms: u64,
    pub size_bytes: u64,
    pub file_count: u64,
    pub documents: u64,
    pub collections: std::collections::BTreeMap<String, u64>,
    pub segments: usize,
    pub wal_file: String,
    pub last_lsn: u64,
    pub checkpoint_lsn: u64,
    pub next_lsn: u64,
    pub blob_files: u64,
    pub blob_bytes: u64,
    pub auto: bool,
    pub trigger: String,
    pub protocol: String,
    pub protocol_version: String,
    pub engine_version: String,
    pub format: u32,
}

impl BackupRecord {
    fn from_metadata(metadata: BackupMetadata, path: &Path) -> BackupRecord {
        BackupRecord {
            name: metadata.name,
            path: path.display().to_string(),
            created_at: metadata.created_at,
            duration_ms: metadata.duration_ms,
            size_bytes: metadata.size_bytes,
            file_count: metadata.file_count,
            documents: metadata.documents,
            collections: metadata.collections,
            segments: metadata.segments,
            wal_file: metadata.wal_file,
            last_lsn: metadata.last_lsn,
            checkpoint_lsn: metadata.checkpoint_lsn,
            next_lsn: metadata.next_lsn,
            blob_files: metadata.blob_files,
            blob_bytes: metadata.blob_bytes,
            auto: metadata.auto,
            trigger: metadata.trigger,
            protocol: metadata.protocol,
            protocol_version: metadata.protocol_version,
            engine_version: metadata.engine_version,
            format: metadata.format,
        }
    }
}

#[derive(Default)]
struct ManagerState {
    running: bool,
    total_runs: u64,
    success_count: u64,
    failure_count: u64,
    last_attempt_at: Option<String>,
    last_success_at: Option<String>,
    last_error: Option<String>,
    last_duration_ms: Option<u64>,
    last_backup: Option<BackupRecord>,
    next_run_at: Option<String>,
    backups: Vec<BackupRecord>,
}

/// 自动备份管理器：由 `jsonlite serve` 进程持有，也可在测试中单独驱动。
pub struct BackupManager {
    config: BackupConfig,
    store: JsonEngineStore,
    state: Mutex<ManagerState>,
    cv: Condvar,
    run_lock: Mutex<()>,
    stop: AtomicBool,
}

fn now_text() -> String {
    Local::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn next_run_text(interval_secs: u64) -> String {
    let interval = chrono::Duration::seconds(interval_secs.min(i64::MAX as u64) as i64);
    (Local::now() + interval).to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn json_value(value: serde_json::Value) -> Value {
    Value::from_json(&value)
}

fn protocol_summary() -> serde_json::Value {
    json!({
        "name": PROTOCOL_NAME,
        "version": PROTOCOL_VERSION,
        "header": PROTOCOL_HEADER,
        "headerValue": PROTOCOL_HEADER_VALUE,
        "versionHeader": PROTOCOL_VERSION_HEADER,
        "versionHeaderValue": PROTOCOL_VERSION_HEADER_VALUE,
    })
}

/// 未启用自动备份时的状态结构，字段与启用时保持一致。
pub fn disabled_status_value() -> Value {
    json_value(json!({
        "enabled": false,
        "backupDir": null,
        "intervalSeconds": null,
        "keep": null,
        "running": false,
        "totalRuns": 0,
        "successCount": 0,
        "failureCount": 0,
        "lastAttemptAt": null,
        "lastSuccessAt": null,
        "lastError": null,
        "lastDurationMs": null,
        "nextRunAt": null,
        "lastBackup": null,
        "backupCount": 0,
        "backups": [],
        "protocol": protocol_summary(),
    }))
}

/// 解析备份间隔：支持纯数字秒，或 `30s` / `5m` / `2h` / `1d`。
pub fn parse_interval_secs(raw: &str) -> Result<u64, EngineError> {
    let text = raw.trim().to_ascii_lowercase();
    if text.is_empty() {
        return Err(EngineError::Validation("备份间隔不能为空".into()));
    }
    let (number, multiplier) = if let Some(rest) = text.strip_suffix('s') {
        (rest, 1u64)
    } else if let Some(rest) = text.strip_suffix('m') {
        (rest, 60u64)
    } else if let Some(rest) = text.strip_suffix('h') {
        (rest, 3600u64)
    } else if let Some(rest) = text.strip_suffix('d') {
        (rest, 86400u64)
    } else {
        (text.as_str(), 1u64)
    };
    let value = number
        .trim()
        .parse::<u64>()
        .map_err(|_| EngineError::Validation(format!("无法解析备份间隔：{raw}")))?;
    let seconds = value
        .checked_mul(multiplier)
        .ok_or_else(|| EngineError::Validation("备份间隔过大".into()))?;
    if seconds == 0 {
        return Err(EngineError::Validation("备份间隔必须大于 0 秒".into()));
    }
    Ok(seconds)
}

fn dir_metrics(root: &Path) -> Result<(u64, u64), EngineError> {
    let mut files = 0u64;
    let mut bytes = 0u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(path) = stack.pop() {
        let Ok(entries) = fs::read_dir(&path) else {
            continue;
        };
        for entry in entries.flatten() {
            let file_type = match entry.file_type() {
                Ok(value) => value,
                Err(_) => continue,
            };
            if file_type.is_dir() {
                stack.push(entry.path());
            } else if file_type.is_file() {
                files += 1;
                bytes += entry.metadata().map(|meta| meta.len()).unwrap_or(0);
            }
        }
    }
    Ok((files, bytes))
}

/// 扫描备份目录：只认以 `backup-` 开头且带合法元数据的目录，按时间新到旧排序。
fn discover_backups(dir: &Path) -> Vec<BackupRecord> {
    let mut records: Vec<BackupRecord> = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return records;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if !name.starts_with(BACKUP_PREFIX) {
            continue;
        }
        let Ok(raw) = fs::read(path.join(BACKUP_METADATA_FILE)) else {
            continue;
        };
        let Ok(metadata) = serde_json::from_slice::<BackupMetadata>(&raw) else {
            continue;
        };
        records.push(BackupRecord::from_metadata(metadata, &path));
    }
    records.sort_by(|left, right| {
        right
            .created_at
            .cmp(&left.created_at)
            .then_with(|| right.name.cmp(&left.name))
    });
    records
}

fn cleanup_stale_dirs(dir: &Path, prefixes: &[&str]) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if prefixes.iter().any(|prefix| name.starts_with(prefix)) {
            let _ = fs::remove_dir_all(&path);
        }
    }
}

impl BackupManager {
    /// 创建管理器：校验目录（必须在数据目录之外）、建立备份目录并清理崩溃残留临时目录。
    pub fn new(store: JsonEngineStore, config: BackupConfig) -> Result<Arc<BackupManager>, EngineError> {
        if config.interval_secs == 0 || config.keep == 0 {
            return Err(EngineError::Validation(
                "备份间隔与保留数量必须大于 0".into(),
            ));
        }
        if config.dir.as_os_str().is_empty() {
            return Err(EngineError::Validation("备份目录不能为空".into()));
        }
        fs::create_dir_all(&config.dir)?;
        let dir = fs::canonicalize(&config.dir)?;
        let root = fs::canonicalize(store.root())?;
        if dir == root || dir.starts_with(&root) {
            return Err(EngineError::Validation(format!(
                "备份目录不能位于数据目录内：{}",
                dir.display()
            )));
        }
        let config = BackupConfig { dir, ..config };
        cleanup_stale_dirs(&config.dir, &[TEMP_PREFIX, VERIFY_PREFIX]);
        let backups = discover_backups(&config.dir);
        Ok(Arc::new(BackupManager {
            config,
            store,
            state: Mutex::new(ManagerState {
                backups,
                ..ManagerState::default()
            }),
            cv: Condvar::new(),
            run_lock: Mutex::new(()),
            stop: AtomicBool::new(false),
        }))
    }

    pub fn config(&self) -> &BackupConfig {
        &self.config
    }

    pub fn backup_dir(&self) -> &Path {
        &self.config.dir
    }

    /// 启动后台定时线程，返回线程句柄（测试可用 [`Self::stop`] + join 结束）。
    pub fn start(self: &Arc<Self>) -> Result<JoinHandle<()>, EngineError> {
        let manager = Arc::clone(self);
        {
            let mut state = manager.state.lock();
            state.next_run_at = Some(next_run_text(manager.config.interval_secs));
        }
        thread::Builder::new()
            .name("jsonlite-backup".into())
            .spawn(move || manager.scheduler_loop())
            .map_err(|error| EngineError::Internal(format!("启动自动备份线程失败：{error}")))
    }

    /// 请求停止定时线程（幂等）。
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        let mut state = self.state.lock();
        state.next_run_at = None;
        drop(state);
        self.cv.notify_all();
    }

    fn scheduler_loop(self: Arc<Self>) {
        let interval = Duration::from_secs(self.config.interval_secs);
        let mut next = Instant::now() + interval;
        loop {
            if self.stop.load(Ordering::Acquire) {
                break;
            }
            let now = Instant::now();
            if now >= next {
                let _ = self.run_once("scheduled");
                next = Instant::now() + interval;
                let mut state = self.state.lock();
                state.next_run_at = Some(next_run_text(self.config.interval_secs));
                drop(state);
                continue;
            }
            let mut state = self.state.lock();
            if self.stop.load(Ordering::Acquire) {
                break;
            }
            let wait = next.saturating_duration_since(Instant::now());
            if wait.is_zero() {
                continue;
            }
            let result = self.cv.wait_for(&mut state, wait);
            drop(state);
            if self.stop.load(Ordering::Acquire) {
                break;
            }
            if result.timed_out() {
                continue;
            }
        }
    }

    /// 立即执行一次备份（手动触发或定时线程触发）。同名并发会串行执行。
    pub fn run_once(&self, trigger: &str) -> Result<BackupRecord, EngineError> {
        let _serial = self.run_lock.lock();
        let started = Instant::now();
        {
            let mut state = self.state.lock();
            state.running = true;
            state.total_runs += 1;
            state.last_attempt_at = Some(now_text());
            drop(state);
            self.cv.notify_all();
        }
        let result = self.execute_backup(trigger, started);
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let mut state = self.state.lock();
        state.running = false;
        state.last_duration_ms = Some(elapsed_ms);
        let outcome = match result {
            Ok(record) => {
                state.success_count += 1;
                state.last_success_at = Some(now_text());
                state.last_error = None;
                state.last_backup = Some(record.clone());
                state.backups = discover_backups(&self.config.dir);
                Ok(record)
            }
            Err(error) => {
                state.failure_count += 1;
                state.last_error = Some(error.to_string());
                Err(error)
            }
        };
        drop(state);
        self.cv.notify_all();
        outcome
    }

    fn execute_backup(&self, trigger: &str, started: Instant) -> Result<BackupRecord, EngineError> {
        let dir = &self.config.dir;
        fs::create_dir_all(dir)?;
        cleanup_stale_dirs(dir, &[TEMP_PREFIX]);

        let now = Local::now();
        let base = format!("{BACKUP_PREFIX}{}", now.format("%Y%m%d-%H%M%S"));
        let mut name = base.clone();
        let mut suffix = 2u32;
        while dir.join(&name).exists() {
            name = format!("{base}-{suffix}");
            suffix += 1;
        }
        let suffix_id = Uuid::new_v4().simple().to_string();
        let temp = dir.join(format!("{TEMP_PREFIX}{name}-{}", &suffix_id[..8]));
        if temp.exists() {
            let _ = fs::remove_dir_all(&temp);
        }

        // 1) 在线一致性快照（manifest + segments + WAL + blobs）。
        let info = match self.store.online_backup_to(&temp) {
            Ok(info) => info,
            Err(error) => {
                let _ = fs::remove_dir_all(&temp);
                return Err(error);
            }
        };
        let (data_files, data_bytes) = match dir_metrics(&temp) {
            Ok(value) => value,
            Err(error) => {
                let _ = fs::remove_dir_all(&temp);
                return Err(error);
            }
        };
        let collections: std::collections::BTreeMap<String, u64> =
            info.collections.into_iter().collect();
        let metadata = BackupMetadata {
            format: BACKUP_FORMAT_VERSION,
            protocol: PROTOCOL_NAME.to_string(),
            protocol_version: PROTOCOL_VERSION.to_string(),
            name: name.clone(),
            created_at: now.to_rfc3339_opts(SecondsFormat::Millis, true),
            duration_ms: started.elapsed().as_millis() as u64,
            last_lsn: info.last_lsn,
            checkpoint_lsn: info.checkpoint_lsn,
            next_lsn: info.next_lsn,
            documents: info.documents,
            collections,
            segments: info.segments,
            wal_file: info.wal_file,
            blob_files: info.blob_files,
            blob_bytes: info.blob_bytes,
            size_bytes: data_bytes,
            file_count: data_files,
            engine_version: crate::VERSION.to_string(),
            auto: trigger == "scheduled",
            trigger: trigger.to_string(),
        };
        let raw = match serde_json::to_string_pretty(&metadata) {
            Ok(text) => format!("{text}\n"),
            Err(error) => {
                let _ = fs::remove_dir_all(&temp);
                return Err(EngineError::Internal(format!(
                    "备份元数据序列化失败：{error}"
                )));
            }
        };

        // 2) 写元数据并落盘，然后整目录原子发布。
        if let Err(error) = atomic_write_text(&temp.join(BACKUP_METADATA_FILE), &raw) {
            let _ = fs::remove_dir_all(&temp);
            return Err(EngineError::Io(std::io::Error::new(
                error.kind(),
                format!("写入备份元数据失败：{error}"),
            )));
        }
        let final_path = dir.join(&name);
        if final_path.exists() {
            let _ = fs::remove_dir_all(&temp);
            return Err(EngineError::Validation(format!(
                "备份目录已存在：{}",
                final_path.display()
            )));
        }
        if let Err(error) = fs::rename(&temp, &final_path) {
            let _ = fs::remove_dir_all(&temp);
            return Err(EngineError::Io(std::io::Error::new(
                error.kind(),
                format!("原子发布备份目录失败（{} -> {}）：{error}", temp.display(), final_path.display()),
            )));
        }
        fsync_dir(dir);

        // 3) 保留策略：仅在新备份成功发布后清理最旧备份。
        if let Err(error) = self.prune() {
            eprintln!("[backup] 清理过期备份失败：{error}");
        }

        let record_path = match fs::canonicalize(&final_path) {
            Ok(path) => path,
            Err(_) => final_path,
        };
        let mut record = BackupRecord::from_metadata(metadata, &record_path);
        if let Ok((files, bytes)) = dir_metrics(&record_path) {
            record.file_count = files;
            record.size_bytes = bytes;
        }
        record.duration_ms = started.elapsed().as_millis() as u64;
        Ok(record)
    }

    fn prune(&self) -> Result<usize, EngineError> {
        let backups = discover_backups(&self.config.dir);
        let mut removed = 0usize;
        for record in backups.iter().skip(self.config.keep) {
            let path = PathBuf::from(&record.path);
            // 双重保险：只删除备份根目录下、名称带备份前缀的目录。
            let inside = path.starts_with(&self.config.dir);
            let named = path
                .file_name()
                .map(|value| value.to_string_lossy().starts_with(BACKUP_PREFIX))
                .unwrap_or(false);
            if !inside || !named {
                continue;
            }
            match fs::remove_dir_all(&path) {
                Ok(()) => removed += 1,
                Err(error) => eprintln!("[backup] 删除旧备份 {} 失败：{error}", path.display()),
            }
        }
        if removed > 0 {
            fsync_dir(&self.config.dir);
        }
        Ok(removed)
    }

    /// 查询自动备份状态（含最近备份列表）。
    pub fn status_value(&self) -> Value {
        let state = self.state.lock();
        let value = json!({
            "enabled": true,
            "backupDir": self.config.dir.display().to_string(),
            "intervalSeconds": self.config.interval_secs,
            "keep": self.config.keep,
            "running": state.running,
            "totalRuns": state.total_runs,
            "successCount": state.success_count,
            "failureCount": state.failure_count,
            "lastAttemptAt": state.last_attempt_at,
            "lastSuccessAt": state.last_success_at,
            "lastError": state.last_error,
            "lastDurationMs": state.last_duration_ms,
            "nextRunAt": state.next_run_at,
            "lastBackup": state.last_backup,
            "backupCount": state.backups.len(),
            "backups": state.backups,
            "protocol": protocol_summary(),
        });
        drop(state);
        json_value(value)
    }

    /// 仅返回备份列表。
    pub fn list_value(&self) -> Value {
        let backups = discover_backups(&self.config.dir);
        let count = backups.len();
        let value = json!({
            "backupDir": self.config.dir.display().to_string(),
            "keep": self.config.keep,
            "count": count,
            "backups": backups,
        });
        json_value(value)
    }

    /// 把指定（或最新）备份还原到隔离临时目录并运行 `fsck`，验证备份确实可还原。
    pub fn verify_backup(&self, name: Option<&str>) -> Result<Value, EngineError> {
        // 与备份执行 / 保留策略清理互斥，避免验证过程中备份被删除。
        let _serial = self.run_lock.lock();
        let backups = discover_backups(&self.config.dir);
        let selected = match name {
            Some(name) if !name.trim().is_empty() => backups
                .into_iter()
                .find(|record| record.name == name.trim())
                .ok_or_else(|| EngineError::Validation(format!("备份不存在：{name}")))?,
            _ => backups
                .into_iter()
                .next()
                .ok_or_else(|| EngineError::Validation("没有可验证的备份".into()))?,
        };
        let started = Instant::now();
        let suffix = Uuid::new_v4().simple().to_string();
        let temp = self
            .config
            .dir
            .join(format!("{VERIFY_PREFIX}{}", &suffix[..12]));
        if temp.exists() {
            let _ = fs::remove_dir_all(&temp);
        }
        let result = (|| -> Result<Value, EngineError> {
            maintenance::restore(&selected.path, &temp)?;
            let report = maintenance::fsck(&temp)?;
            let fsck_ok = matches!(report.get("ok"), Some(Value::Bool(true)));
            Ok(json_value(json!({
                "verified": fsck_ok,
                "name": selected.name,
                "path": selected.path,
                "createdAt": selected.created_at,
                "documents": selected.documents,
                "collections": selected.collections,
                "durationMs": started.elapsed().as_millis() as u64,
                "fsck": report,
                "verifiedAt": now_text(),
            })))
        })();
        let _ = fs::remove_dir_all(&temp);
        fsync_dir(&self.config.dir);
        result
    }
}
