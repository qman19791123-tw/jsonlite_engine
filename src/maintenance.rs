//! 启动自检与离线修复：`fsck` / `repair` / `backup` / `restore`。
//!
//! 与 Python 版 `engine/maintenance.py` 对齐：这些函数直接读 manifest 与
//! segment，不通过 [`JsonEngine`](crate::engine::JsonEngine) 打开数据库，
//! 因此 manifest 引用缺失 segment 时也能检查和修复。

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value as Json};
use uuid::Uuid;

use crate::engine::{FORMAT_NAME, FORMAT_VERSION, MANIFEST_FILE, SEGMENTS_DIR, WAL_DIR};
use crate::errors::EngineError;
use crate::files::{atomic_write_text, ProcessLock};
use crate::segment::Segment;
use crate::value::Value;
use crate::wal::{read_wal, WALWriter};

fn read_manifest(root: &Path) -> Result<Json, EngineError> {
    let path = root.join(MANIFEST_FILE);
    if !path.is_file() {
        return Err(EngineError::Corruption(format!(
            "manifest.json 不存在：{}",
            path.display()
        )));
    }
    let raw = fs::read_to_string(&path)?;
    let data: Json = serde_json::from_str(&raw)
        .map_err(|error| EngineError::Corruption(format!("manifest.json 无法解析：{error}")))?;
    let format = data.get("format").and_then(Json::as_str).unwrap_or("");
    if format != FORMAT_NAME {
        return Err(EngineError::Corruption(format!(
            "不是 jsonlite-engine 数据库：{format}"
        )));
    }
    let version = data.get("version").and_then(Json::as_u64).unwrap_or(0);
    if version != FORMAT_VERSION as u64 {
        return Err(EngineError::Corruption(format!(
            "不支持的 manifest 版本：{version}"
        )));
    }
    Ok(data)
}

fn lock_root(root: &Path) -> Result<ProcessLock, EngineError> {
    let mut lock = ProcessLock::new(root.join(".lock"));
    lock.acquire().map_err(|error| {
        EngineError::Locked(format!("数据库正在被其他进程使用：{}（{error}）", root.display()))
    })?;
    Ok(lock)
}

fn manifest_segments(manifest: &Json) -> Vec<String> {
    manifest
        .get("segments")
        .and_then(Json::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn manifest_u64(manifest: &Json, key: &str, fallback: u64) -> u64 {
    manifest.get(key).and_then(Json::as_u64).unwrap_or(fallback)
}

fn manifest_text(manifest: &Json, key: &str) -> String {
    manifest
        .get(key)
        .and_then(Json::as_str)
        .unwrap_or("")
        .to_string()
}

fn text(value: impl Into<String>) -> Value {
    Value::Str(value.into())
}

fn number(value: impl Into<i128>) -> Value {
    Value::Int(value.into())
}

fn bool_value(value: bool) -> Value {
    Value::Bool(value)
}

fn object(items: Vec<(&str, Value)>) -> Value {
    Value::Object(
        items
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect(),
    )
}

fn strings(items: &[String]) -> Value {
    Value::Array(items.iter().cloned().map(Value::Str).collect())
}

/// 读取 manifest 并检查 segment / WAL 完整性。
pub fn fsck(root: impl AsRef<Path>) -> Result<Value, EngineError> {
    let root = fs::canonicalize(root.as_ref())?;
    let _lock = lock_root(&root)?;
    let manifest = read_manifest(&root)?;
    let mut issues: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let mut segments: Vec<Value> = Vec::new();
    let mut valid_segments: Vec<String> = Vec::new();
    let mut max_seq = 0u64;

    for relative in manifest_segments(&manifest) {
        let path = root.join(&relative);
        if !path.is_file() {
            issues.push(format!("segment 缺失：{relative}"));
            segments.push(object(vec![("file", text(&relative)), ("ok", bool_value(false))]));
            continue;
        }
        match Segment::open(&path) {
            Ok(segment) => {
                let entries = segment.entries();
                let count = entries.len();
                let max_entry_seq = entries
                    .iter()
                    .map(|(_, entry)| entry.seq)
                    .max()
                    .unwrap_or(0);
                max_seq = max_seq.max(max_entry_seq);
                valid_segments.push(relative.clone());
                segments.push(object(vec![
                    ("file", text(&relative)),
                    ("ok", bool_value(true)),
                    ("records", number(count as i128)),
                    ("max_seq", number(max_entry_seq as i128)),
                ]));
            }
            Err(error) => {
                issues.push(format!("segment 损坏：{relative}：{error}"));
                segments.push(object(vec![("file", text(&relative)), ("ok", bool_value(false))]));
            }
        }
    }

    let known: std::collections::HashSet<String> =
        manifest_segments(&manifest).into_iter().collect();
    let mut orphans: Vec<String> = Vec::new();
    let segments_dir = root.join(SEGMENTS_DIR);
    if segments_dir.is_dir() {
        let mut names: Vec<PathBuf> = fs::read_dir(&segments_dir)?
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path.extension().and_then(|value| value.to_str()) == Some("jdb"))
            .collect();
        names.sort();
        for path in names {
            let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
                continue;
            };
            let relative = format!("{SEGMENTS_DIR}/{name}");
            if !known.contains(&relative) {
                orphans.push(relative);
            }
        }
    }
    if !orphans.is_empty() {
        warnings.push(format!("存在未引用的 segment：{} 个", orphans.len()));
    }

    let checkpoint = manifest_u64(&manifest, "checkpoint_lsn", 0);
    if checkpoint < max_seq {
        warnings.push(format!(
            "checkpoint_lsn={checkpoint} 小于 segment 最大序号 {max_seq}"
        ));
    }
    if checkpoint > max_seq + 1 {
        warnings.push("checkpoint_lsn 大于当前 segment 最大序号，可能引用缺失段".to_string());
    }

    let wal_file = manifest_text(&manifest, "wal_file");
    let wal_info = if wal_file.is_empty() {
        issues.push("WAL 缺失：".to_string());
        object(vec![("file", text("")), ("ok", bool_value(false))])
    } else {
        let wal_path = root.join(&wal_file);
        if !wal_path.is_file() {
            issues.push(format!("WAL 缺失：{wal_file}"));
            object(vec![("file", text(&wal_file)), ("ok", bool_value(false))])
        } else {
            match read_wal(&wal_path, 0) {
                Ok((transactions, max_txid, valid_end)) => {
                    let size = wal_path.metadata().map(|meta| meta.len()).unwrap_or(0);
                    if valid_end < size {
                        warnings.push("WAL 尾部存在不完整记录，打开时会截断".to_string());
                    }
                    object(vec![
                        ("file", text(&wal_file)),
                        ("ok", bool_value(true)),
                        ("transactions", number(transactions.len() as i128)),
                        ("max_txid", number(max_txid as i128)),
                        ("valid_end", number(valid_end as i128)),
                        ("size", number(size as i128)),
                    ])
                }
                Err(error) => {
                    issues.push(format!("WAL 损坏：{error}"));
                    object(vec![("file", text(&wal_file)), ("ok", bool_value(false))])
                }
            }
        }
    };

    Ok(object(vec![
        ("ok", bool_value(issues.is_empty())),
        ("root", text(root.to_string_lossy().to_string())),
        (
            "issues",
            Value::Array(issues.iter().cloned().map(Value::Str).collect()),
        ),
        (
            "warnings",
            Value::Array(warnings.iter().cloned().map(Value::Str).collect()),
        ),
        ("segments", Value::Array(segments)),
        ("orphan_segments", strings(&orphans)),
        ("wal", wal_info),
        ("checkpoint_lsn", number(checkpoint as i128)),
        (
            "manifest_next_lsn",
            number(manifest_u64(&manifest, "next_lsn", 1) as i128),
        ),
        ("manifest_segments", strings(&manifest_segments(&manifest))),
        ("valid_segments", strings(&valid_segments)),
        ("max_segment_seq", number(max_seq as i128)),
    ]))
}

/// 移除缺失/损坏的 segment 引用，修正 checkpoint 与 WAL。
pub fn repair(root: impl AsRef<Path>) -> Result<Value, EngineError> {
    let root = fs::canonicalize(root.as_ref())?;
    let _lock = lock_root(&root)?;
    let manifest = read_manifest(&root)?;
    let mut actions: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let mut valid: Vec<String> = Vec::new();
    let mut max_seq = 0u64;

    for relative in manifest_segments(&manifest) {
        let path = root.join(&relative);
        if !path.is_file() {
            actions.push(format!("移除缺失 segment 引用：{relative}"));
            continue;
        }
        match Segment::open(&path) {
            Ok(segment) => {
                max_seq = max_seq.max(
                    segment
                        .entries()
                        .iter()
                        .map(|(_, entry)| entry.seq)
                        .max()
                        .unwrap_or(0),
                );
                valid.push(relative);
            }
            Err(error) => actions.push(format!("移除损坏 segment 引用：{relative}（{error}）")),
        }
    }

    let checkpoint = max_seq;
    let old_checkpoint = manifest_u64(&manifest, "checkpoint_lsn", 0);
    if old_checkpoint != checkpoint {
        actions.push(format!(
            "checkpoint_lsn：{old_checkpoint} -> {checkpoint}"
        ));
    }
    let mut updated: Map<String, Json> = manifest.as_object().cloned().unwrap_or_default();
    updated.insert(
        "segments".to_string(),
        Json::Array(valid.iter().cloned().map(Json::String).collect()),
    );
    updated.insert("checkpoint_lsn".to_string(), Json::from(checkpoint));
    let next_lsn = manifest_u64(&manifest, "next_lsn", 1)
        .max(checkpoint + 1)
        .max(1);
    updated.insert("next_lsn".to_string(), Json::from(next_lsn));

    let wal_file = manifest_text(&manifest, "wal_file");
    let wal_path = if wal_file.is_empty() {
        None
    } else {
        Some(root.join(&wal_file))
    };
    let mut new_wal_file: Option<String> = None;
    match wal_path {
        Some(path) if path.is_file() => match read_wal(&path, 0) {
            Ok(_) => {}
            Err(error) => {
                let bad = PathBuf::from(format!("{}.bad", path.display()));
                let _ = fs::rename(&path, &bad);
                let relative = new_wal_name(checkpoint);
                create_wal(&root.join(&relative))?;
                actions.push(format!(
                    "隔离损坏 WAL 为 {}，创建新 WAL",
                    bad.file_name()
                        .map(|name| name.to_string_lossy().to_string())
                        .unwrap_or_default()
                ));
                warnings.push(format!("损坏 WAL 原因为：{error}"));
                new_wal_file = Some(relative);
            }
        },
        _ => {
            let relative = new_wal_name(checkpoint);
            create_wal(&root.join(&relative))?;
            actions.push(format!("创建新的空 WAL：{relative}"));
            if old_checkpoint > checkpoint {
                warnings.push("旧 WAL 缺失，部分未归档事务可能无法恢复".to_string());
            }
            new_wal_file = Some(relative);
        }
    }
    if let Some(relative) = &new_wal_file {
        updated.insert("wal_file".to_string(), Json::String(relative.clone()));
    }

    let mut raw = serde_json::to_string_pretty(&Json::Object(updated.clone()))
        .map_err(|error| EngineError::Internal(format!("manifest 序列化失败：{error}")))?;
    raw.push('\n');
    atomic_write_text(&root.join(MANIFEST_FILE), &raw)?;
    actions.push("manifest.json 已原子更新".to_string());

    Ok(object(vec![
        ("ok", bool_value(true)),
        ("root", text(root.to_string_lossy().to_string())),
        (
            "actions",
            Value::Array(actions.iter().cloned().map(Value::Str).collect()),
        ),
        (
            "warnings",
            Value::Array(warnings.iter().cloned().map(Value::Str).collect()),
        ),
        ("segments", strings(&valid)),
        ("checkpoint_lsn", number(checkpoint as i128)),
        ("next_lsn", number(next_lsn as i128)),
        (
            "wal_file",
            text(
                updated
                    .get("wal_file")
                    .and_then(Json::as_str)
                    .unwrap_or(""),
            ),
        ),
    ]))
}

fn new_wal_name(checkpoint: u64) -> String {
    let suffix = Uuid::new_v4().simple().to_string();
    format!(
        "{WAL_DIR}/wal-{checkpoint:020}-{}.wal",
        &suffix[..12]
    )
}

fn create_wal(path: &Path) -> Result<(), EngineError> {
    let mut writer = WALWriter::create(path)?;
    writer.close();
    Ok(())
}

/// 递归复制目录；`skip_runtime` 为真时跳过 `.lock` 与 `*.tmp`。
fn copy_tree(source: &Path, target: &Path, skip_runtime: bool) -> Result<(), EngineError> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name();
        let name_text = name.to_string_lossy();
        if skip_runtime && (name_text == ".lock" || name_text.ends_with(".tmp")) {
            continue;
        }
        let from = entry.path();
        let to = target.join(&name);
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            copy_tree(&from, &to, skip_runtime)?;
        } else if file_type.is_file() {
            fs::copy(&from, &to)?;
        }
    }
    Ok(())
}

/// 备份到新目录（目标必须不存在）。
pub fn backup(root: impl AsRef<Path>, to: impl AsRef<Path>) -> Result<PathBuf, EngineError> {
    let root = fs::canonicalize(root.as_ref())?;
    let to = to.as_ref();
    if to.exists() {
        return Err(EngineError::Validation(format!(
            "备份目标已存在：{}",
            to.display()
        )));
    }
    let _lock = lock_root(&root)?;
    copy_tree(&root, to, true)?;
    Ok(to.to_path_buf())
}

/// 从备份恢复（目标必须为空或不存在）。
pub fn restore(source: impl AsRef<Path>, to: impl AsRef<Path>) -> Result<PathBuf, EngineError> {
    let source = fs::canonicalize(source.as_ref())?;
    let to = to.as_ref();
    if to.exists()
        && fs::read_dir(to)
            .map(|mut entries| entries.next().is_some())
            .unwrap_or(false)
    {
        return Err(EngineError::Validation(format!(
            "恢复目标非空：{}",
            to.display()
        )));
    }
    fs::create_dir_all(to)?;
    copy_tree(&source, to, false)?;
    Ok(to.to_path_buf())
}
