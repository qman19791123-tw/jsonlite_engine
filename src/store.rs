//! 业务存储层：在引擎之上提供表结构、唯一约束、二级索引、分页查询、
//! 聚合、blob 外置与全文检索，对应 Python 版 `engine_store.py`。
//!
//! 磁盘格式（与 Python 版并存，不覆盖对方文件）：
//!
//! - 元数据：collection `__jsonlite_meta__`，doc_id 即表名，文档结构
//!   `{table, columns, unique_columns, indexes:{hash, order}}`，与 Python 完全一致。
//! - 索引快照：`indexes/<table>.idx.gz`（gzip + JSON）。Python 版写的是
//!   `indexes/<table>.pkl.gz`（pickle）。两者互不读取、互不覆盖；索引完全可以从
//!   文档重建，因此这不算更改磁盘格式。
//! - 全文检索：`tantivy/` 嵌入式 Tantivy 索引（二进制）。FTS 目录不写 JSON；
//!   旧版 `indexes/fts_rust/`（manifest.json / shard-*.json.gz / delta.jsonl）
//!   已废弃，打开数据库时自动清理。
//!
//! 与 Python 版的行为差异（均有注释标注）：
//!
//! - `reload()` 不重新打开引擎：进程独占锁保证没有外部写入，重新打开没有意义；
//!   它只重读元数据与索引快照。
//! - 不支持从旧 `JsonDatabase` 目录自动迁移（该能力仍留在 Python 版，先跑一次即可）。
//! - 浮点等值比较在 `Float`/`Float` 与 `Int`/`Float` 上按数值精确比较，
//!   `Decimal` 与 `Float` 混比时按十进制字面量比较（Python 用二进制精确比较）。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::ops::Bound;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::cache::CacheStats;
use crate::engine::{EngineConfig, EngineStats, JsonEngine};
use crate::errors::EngineError;
use crate::files::{atomic_write_bytes, link_or_copy_file};
use crate::value::Value;

/// 表结构元数据所在的 collection。
pub const META_COLLECTION: &str = "__jsonlite_meta__";
/// blob 根目录名。
pub const BLOB_ROOT: &str = "blobs";

/// 通用原子批次操作：一次提交內全部成功或全部失敗。
#[derive(Clone, Debug)]
pub enum BatchOp {
    Insert { table: String, document: Value },
    Update { table: String, id: String, changes: Value },
    Delete { table: String, id: String },
}
/// 索引根目录名。
pub const INDEX_ROOT: &str = "indexes";
/// 索引快照格式版本（Rust 自有格式，见模块注释）。
pub const INDEX_FORMAT: u32 = 2;
/// 存储层配置。
#[derive(Clone, Debug)]
pub struct StoreOptions {
    /// 超过该字符数的字符串外置到 blob 文件；<= 0 表示关闭。
    pub blob_threshold: i64,
    pub cache_bytes: usize,
    pub memtable_bytes: usize,
    /// 活跃 WAL 超过该字节数时提前刷盘并轮转 WAL。
    pub wal_bytes: usize,
    pub sync_writes: bool,
    pub compact_segments: usize,
    /// 索引快照后台保存间隔。
    pub index_save_interval: Duration,
}

impl Default for StoreOptions {
    fn default() -> Self {
        StoreOptions {
            blob_threshold: 150,
            // 解码文档缓存收紧到 8MB：10 万级数据下 64MB 缓存条目实际占用可达数百 MB，
            // 預設給足熱資料快取（實際依資料量 lazy 使用，不會一次配置完）；
            // 可用 --cache-bytes / JSONLITE_CACHE_BYTES 覆蓋。
            cache_bytes: 128 * 1024 * 1024,
            memtable_bytes: 16 * 1024 * 1024,
            wal_bytes: 4 * 1024 * 1024,
            sync_writes: true,
            compact_segments: 8,
            index_save_interval: Duration::from_secs(30),
        }
    }
}

impl StoreOptions {
    fn engine_config(&self) -> EngineConfig {
        EngineConfig {
            cache_bytes: self.cache_bytes,
            memtable_bytes: self.memtable_bytes,
            wal_bytes: self.wal_bytes,
            sync_writes: self.sync_writes,
            max_document_bytes: EngineConfig::default().max_document_bytes,
            compact_segments: self.compact_segments,
        }
    }
}

// ============================================================ 表结构与比较

/// 表结构。
#[derive(Clone, Debug, PartialEq)]
struct Schema {
    table: String,
    columns: Vec<String>,
    unique_columns: Vec<String>,
    hash: Vec<String>,
    order: Vec<String>,
}

impl Schema {
    fn to_value(&self) -> Value {
        fn strings(items: &[String]) -> Value {
            Value::Array(items.iter().cloned().map(Value::Str).collect())
        }
        Value::Object(vec![
            ("table".into(), Value::Str(self.table.clone())),
            ("columns".into(), strings(&self.columns)),
            ("unique_columns".into(), strings(&self.unique_columns)),
            (
                "indexes".into(),
                Value::Object(vec![
                    ("hash".into(), strings(&self.hash)),
                    ("order".into(), strings(&self.order)),
                ]),
            ),
        ])
    }

    fn from_value(table: &str, value: &Value) -> Schema {
        let indexes = value.get("indexes");
        Schema {
            table: table.to_string(),
            columns: string_list(value.get("columns")),
            unique_columns: string_list(value.get("unique_columns")),
            hash: string_list(indexes.and_then(|item| item.get("hash"))),
            order: string_list(indexes.and_then(|item| item.get("order"))),
        }
    }
}

fn string_list(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

/// 数值排序键：优先用 Decimal 精确比较，超出范围时退回 f64。
#[derive(Clone, Debug)]
enum NumKey {
    Dec(Decimal),
    Float(f64),
}

impl NumKey {
    fn from_i128(value: i128) -> NumKey {
        Decimal::from_str(&value.to_string())
            .map(NumKey::Dec)
            .unwrap_or(NumKey::Float(value as f64))
    }

    fn from_f64(value: f64) -> NumKey {
        if value.is_finite() {
            // 与 Python `Decimal(str(value))` 一致：按十进制字面量构造
            Decimal::from_str(&format!("{value}"))
                .map(NumKey::Dec)
                .unwrap_or(NumKey::Float(value))
        } else {
            NumKey::Float(value)
        }
    }

    fn from_text(text: &str) -> NumKey {
        Decimal::from_str(text)
            .map(NumKey::Dec)
            .unwrap_or_else(|_| NumKey::Float(text.parse::<f64>().unwrap_or(f64::NAN)))
    }

    fn as_f64(&self) -> f64 {
        use rust_decimal::prelude::ToPrimitive;
        match self {
            NumKey::Dec(value) => value.to_f64().unwrap_or(f64::NAN),
            NumKey::Float(value) => *value,
        }
    }

    fn compare(&self, other: &NumKey) -> std::cmp::Ordering {
        match (self, other) {
            (NumKey::Dec(left), NumKey::Dec(right)) => left.cmp(right),
            _ => self.as_f64().total_cmp(&other.as_f64()),
        }
    }
}

/// 与 Python `_sort_value` 对应的排序键。
#[derive(Clone, Debug)]
enum SortKey {
    Null,
    Bool(bool),
    Num(NumKey),
    DateTime(String),
    Str(String),
    Uuid(String),
    Json(String),
}

impl SortKey {
    /// 类型桶顺序：null < bool < 数值 < 日期 < 字符串 < UUID < 其它 JSON。
    fn rank(&self) -> u8 {
        match self {
            SortKey::Null => 0,
            SortKey::Bool(_) => 1,
            SortKey::Num(_) => 2,
            SortKey::DateTime(_) => 3,
            SortKey::Str(_) => 4,
            SortKey::Uuid(_) => 5,
            SortKey::Json(_) => 6,
        }
    }
}

impl Ord for SortKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let rank = self.rank().cmp(&other.rank());
        if rank != std::cmp::Ordering::Equal {
            return rank;
        }
        match (self, other) {
            (SortKey::Null, SortKey::Null) => std::cmp::Ordering::Equal,
            (SortKey::Bool(a), SortKey::Bool(b)) => a.cmp(b),
            (SortKey::Num(a), SortKey::Num(b)) => a.compare(b),
            (SortKey::DateTime(a), SortKey::DateTime(b)) => a.cmp(b),
            (SortKey::Str(a), SortKey::Str(b)) => a.cmp(b),
            (SortKey::Uuid(a), SortKey::Uuid(b)) => a.cmp(b),
            (SortKey::Json(a), SortKey::Json(b)) => a.cmp(b),
            _ => std::cmp::Ordering::Equal,
        }
    }
}

impl PartialOrd for SortKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for SortKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for SortKey {}

fn sort_key(value: Option<&Value>) -> SortKey {
    match value {
        None | Some(Value::Null) => SortKey::Null,
        Some(Value::Bool(item)) => SortKey::Bool(*item),
        Some(Value::Int(item)) => SortKey::Num(NumKey::from_i128(*item)),
        Some(Value::Float(item)) => SortKey::Num(NumKey::from_f64(*item)),
        Some(Value::Decimal(text)) => SortKey::Num(NumKey::from_text(text)),
        Some(Value::DateTime(text)) | Some(Value::Date(text)) => SortKey::DateTime(text.clone()),
        Some(Value::Str(text)) => SortKey::Str(text.clone()),
        Some(Value::Uuid(text)) => SortKey::Uuid(text.clone()),
        Some(other) => SortKey::Json(canonical_json(other)),
    }
}

/// 规范化 JSON 文本（对象键排序），用于排序与唯一键。
fn canonical_json(value: &Value) -> String {
    serde_json::to_string(&value.to_json()).unwrap_or_else(|_| "null".to_string())
}

/// 解析 keyset 分頁游標：`{"v": 排序值, "id": doc_id}`（由上一頁最後一筆產生）。
fn parse_cursor(raw: &str) -> Result<(SortKey, String), EngineError> {
    let parsed: serde_json::Value = serde_json::from_str(raw)
        .map_err(|_| EngineError::Validation("cursor 格式不正確".into()))?;
    let value_json = parsed.get("v").cloned().unwrap_or(serde_json::Value::Null);
    let id = parsed
        .get("id")
        .and_then(|item| item.as_str())
        .ok_or_else(|| EngineError::Validation("cursor 缺少 id".into()))?
        .to_string();
    let value = Value::from_json(&value_json);
    Ok((sort_key(Some(&value)), id))
}

/// 与 Python `_unique_key` 对应的等值键。
fn unique_key(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(item) => {
            if *item {
                "bool:1".to_string()
            } else {
                "bool:0".to_string()
            }
        }
        Value::Int(item) => format!("int:{item}"),
        Value::Float(item) => format!("float:{item}"),
        Value::Decimal(item) => format!("decimal:{item}"),
        Value::DateTime(item) => format!("datetime:{item}"),
        Value::Date(item) => format!("date:{item}"),
        Value::Uuid(item) => format!("uuid:{item}"),
        Value::Str(item) => format!("str:{item}"),
        other => format!("json:{}", canonical_json(other)),
    }
}

/// 数值型等值比较。
fn numeric_equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Int(a), Value::Int(b)) => a == b,
        (Value::Float(a), Value::Float(b)) => a == b,
        (Value::Decimal(a), Value::Decimal(b)) => a == b,
        _ => sort_key(Some(left)).cmp(&sort_key(Some(right))) == std::cmp::Ordering::Equal,
    }
}

/// 值等值比较（`value = None` 表示字段缺失）。
fn values_equal(value: Option<&Value>, target: &Value) -> bool {
    let Some(left) = value else {
        return matches!(target, Value::Null);
    };
    match (left, target) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (
            Value::Int(_) | Value::Float(_) | Value::Decimal(_),
            Value::Int(_) | Value::Float(_) | Value::Decimal(_),
        ) => numeric_equal(left, target),
        (Value::Str(a), Value::Str(b)) => a == b,
        (Value::DateTime(a), Value::DateTime(b)) => a == b,
        (Value::Date(a), Value::Date(b)) => a == b,
        (Value::Uuid(a), Value::Uuid(b)) => a == b,
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| values_equal(Some(x), y))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter().all(|(key, item)| {
                    b.iter()
                        .find(|(other, _)| other == key)
                        .map(|(_, other)| values_equal(Some(item), other))
                        .unwrap_or(false)
                })
        }
        _ => false,
    }
}

/// `$has` 通用数组成员匹配：仅对数组字段生效，判断是否包含目标值；
/// target 为数组时表示「命中其中任意一项」。不解析字符串格式，不涉及任何业务字段语义。
fn value_has_member(value: Option<&Value>, target: &Value) -> bool {
    let Some(Value::Array(items)) = value else {
        return false;
    };
    match target {
        Value::Array(targets) => items
            .iter()
            .any(|item| targets.iter().any(|wanted| values_equal(Some(item), wanted))),
        _ => items.iter().any(|item| values_equal(Some(item), target)),
    }
}

/// 条件匹配：`cond` 可以是标量（等值）或操作符对象。
fn match_value(value: Option<&Value>, cond: &Value) -> Result<bool, EngineError> {
    let Value::Object(ops) = cond else {
        return Ok(values_equal(value, cond));
    };
    for (op, target) in ops {
        match op.as_str() {
            "$eq" => {
                if !values_equal(value, target) {
                    return Ok(false);
                }
            }
            "$ne" => {
                if values_equal(value, target) {
                    return Ok(false);
                }
            }
            "$in" => {
                let items = target
                    .as_array()
                    .ok_or_else(|| EngineError::Validation("$in 的值必须是数组".into()))?;
                if !items.iter().any(|item| values_equal(value, item)) {
                    return Ok(false);
                }
            }
            "$has" => {
                if !value_has_member(value, target) {
                    return Ok(false);
                }
            }
            "$gt" | "$gte" | "$lt" | "$lte" => {
                let Some(current) = value else {
                    return Ok(false);
                };
                let left = sort_key(Some(current));
                let right = sort_key(Some(target));
                if left.rank() != right.rank() {
                    return Ok(false);
                }
                let ordering = left.cmp(&right);
                let matched = match op.as_str() {
                    "$gt" => ordering.is_gt(),
                    "$gte" => ordering.is_ge(),
                    "$lt" => ordering.is_lt(),
                    _ => ordering.is_le(),
                };
                if !matched {
                    return Ok(false);
                }
            }
            other => {
                return Err(EngineError::Validation(format!(
                    "不支持的查询操作符：{other}"
                )))
            }
        }
    }
    Ok(true)
}

/// 按业务排序规则比较两个值（供表达式 min/max 等复用）。
pub(crate) fn compare_values(left: &Value, right: &Value) -> std::cmp::Ordering {
    sort_key(Some(left)).cmp(&sort_key(Some(right)))
}

// ============================================================ 二级索引

/// 一列的等值索引和/或有序索引，只存值与 doc_id，不缓存正文。
#[derive(Clone, Debug)]
struct ColumnIndex {
    column: String,
    need_eq: bool,
    need_order: bool,
    values: HashMap<String, Value>,
    eq: Option<HashMap<String, HashSet<String>>>,
    /// BTreeMap<SortKey, BTreeSet<doc_id>>：寫入 O(log N) 增量維護，
    /// 排序、範圍查詢與 keyset 分頁直接按有序結構走，不再重建整條排序 Vec。
    ordered: Option<BTreeMap<SortKey, BTreeSet<String>>>,
}

impl ColumnIndex {
    fn new(column: &str, need_eq: bool, need_order: bool) -> ColumnIndex {
        ColumnIndex {
            column: column.to_string(),
            need_eq,
            need_order,
            values: HashMap::new(),
            eq: if need_eq {
                Some(HashMap::new())
            } else {
                None
            },
            ordered: if need_order { Some(BTreeMap::new()) } else { None },
        }
    }

    fn remove(&mut self, doc_id: &str) {
        let Some(value) = self.values.remove(doc_id) else {
            return;
        };
        if let Some(eq) = self.eq.as_mut() {
            let key = unique_key(&value);
            if let Some(bucket) = eq.get_mut(&key) {
                bucket.remove(doc_id);
                if bucket.is_empty() {
                    eq.remove(&key);
                }
            }
        }
        if let Some(ordered) = self.ordered.as_mut() {
            let key = sort_key(Some(&value));
            let mut remove_key = false;
            if let Some(ids) = ordered.get_mut(&key) {
                ids.remove(doc_id);
                remove_key = ids.is_empty();
            }
            if remove_key {
                ordered.remove(&key);
            }
        }
    }

    fn add(&mut self, doc_id: &str, document: &Value) {
        self.remove(doc_id);
        let value = document.get(&self.column).cloned().unwrap_or(Value::Null);
        if let Some(eq) = self.eq.as_mut() {
            eq.entry(unique_key(&value))
                .or_default()
                .insert(doc_id.to_string());
        }
        if let Some(ordered) = self.ordered.as_mut() {
            ordered
                .entry(sort_key(Some(&value)))
                .or_default()
                .insert(doc_id.to_string());
        }
        self.values.insert(doc_id.to_string(), value);
    }

    /// 批量建索引時插入有序映射（BTreeMap 本身維持順序）。
    fn append(&mut self, doc_id: &str, document: &Value) {
        let value = document.get(&self.column).cloned().unwrap_or(Value::Null);
        if let Some(eq) = self.eq.as_mut() {
            eq.entry(unique_key(&value))
                .or_default()
                .insert(doc_id.to_string());
        }
        if let Some(ordered) = self.ordered.as_mut() {
            ordered
                .entry(sort_key(Some(&value)))
                .or_default()
                .insert(doc_id.to_string());
        }
        self.values.insert(doc_id.to_string(), value);
    }

    fn finalize(&mut self) {}

    fn ensure_order(&mut self) {
        if self.ordered.is_some() {
            return;
        }
        let mut entries: BTreeMap<SortKey, BTreeSet<String>> = BTreeMap::new();
        for (doc_id, value) in &self.values {
            entries
                .entry(sort_key(Some(value)))
                .or_default()
                .insert(doc_id.clone());
        }
        self.ordered = Some(entries);
    }

    /// 純範圍條件（$gt/$gte/$lt/$lte）走 BTreeMap 有序索引 range 取得候選集。
    /// 回傳 None 表示不是純範圍條件，交由一般過濾處理。
    fn range_candidates(&mut self, cond: &Value) -> Option<HashSet<String>> {
        let Value::Object(ops) = cond else {
            return None;
        };
        if ops.is_empty() {
            return None;
        }
        let mut start: Option<(SortKey, bool)> = None; // (key, inclusive)
        let mut end: Option<(SortKey, bool)> = None;
        for (op, target) in ops {
            let key = sort_key(Some(target));
            match op.as_str() {
                "$gte" | "$gt" => {
                    let inclusive = op == "$gte";
                    let replace = match &start {
                        None => true,
                        Some((current, current_inc)) => {
                            key.cmp(current).is_gt()
                                || (key.cmp(current).is_eq() && !inclusive && *current_inc)
                        }
                    };
                    if replace {
                        start = Some((key, inclusive));
                    }
                }
                "$lte" | "$lt" => {
                    let inclusive = op == "$lte";
                    let replace = match &end {
                        None => true,
                        Some((current, current_inc)) => {
                            key.cmp(current).is_lt()
                                || (key.cmp(current).is_eq() && !inclusive && *current_inc)
                        }
                    };
                    if replace {
                        end = Some((key, inclusive));
                    }
                }
                _ => return None,
            }
        }
        if let (Some((start_key, start_inc)), Some((end_key, end_inc))) = (&start, &end) {
            let order = start_key.cmp(end_key);
            if order.is_gt() || (order.is_eq() && (!start_inc || !end_inc)) {
                return Some(HashSet::new());
            }
        }
        self.ensure_order();
        let ordered = self.ordered.as_ref()?;
        let start_bound = match &start {
            None => Bound::Unbounded,
            Some((key, true)) => Bound::Included(key.clone()),
            Some((key, false)) => Bound::Excluded(key.clone()),
        };
        let end_bound = match &end {
            None => Bound::Unbounded,
            Some((key, true)) => Bound::Included(key.clone()),
            Some((key, false)) => Bound::Excluded(key.clone()),
        };
        let mut result: HashSet<String> = HashSet::new();
        for (_, ids) in ordered.range((start_bound, end_bound)) {
            result.extend(ids.iter().cloned());
        }
        Some(result)
    }

    fn matches(&self, doc_id: &str, cond: &Value) -> Result<bool, EngineError> {
        match_value(self.values.get(doc_id), cond)
    }
}

/// 标题/摘要/短正文的小写拼接索引。
#[derive(Clone, Debug)]
struct TextIndex {
    columns: Vec<String>,
    values: HashMap<String, String>,
}

impl TextIndex {
    fn new(columns: Vec<String>) -> TextIndex {
        TextIndex {
            columns,
            values: HashMap::new(),
        }
    }

    fn add(&mut self, doc_id: &str, document: &Value) {
        let mut parts: Vec<String> = Vec::new();
        for column in &self.columns {
            if let Some(value) = document.get(column) {
                collect_index_text(value, &mut parts);
            }
        }
        self.values
            .insert(doc_id.to_string(), parts.join(" ").to_lowercase());
    }

    fn remove(&mut self, doc_id: &str) {
        self.values.remove(doc_id);
    }
}

/// 把字段值（含数组、对象与数字）递归展开为可检索文本。
fn collect_index_text(value: &Value, parts: &mut Vec<String>) {
    match value {
        Value::Str(text)
        | Value::Decimal(text)
        | Value::DateTime(text)
        | Value::Date(text)
        | Value::Uuid(text) => parts.push(text.clone()),
        Value::Bool(flag) => parts.push(flag.to_string()),
        Value::Int(number) => parts.push(number.to_string()),
        Value::Float(number) => parts.push(number.to_string()),
        Value::Array(items) => {
            for item in items {
                collect_index_text(item, parts);
            }
        }
        Value::Object(pairs) => {
            for (_, item) in pairs {
                collect_index_text(item, parts);
            }
        }
        Value::Null => {}
    }
}

fn gzip_compress(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(3));
    let _ = encoder.write_all(data);
    encoder.finish().unwrap_or_default()
}

fn gzip_decompress(data: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut decoder = flate2::read::GzDecoder::new(data);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}

// ============================================================ 内存索引集合

/// 有序的 doc_id 集合（保持首次加入顺序）。
#[derive(Clone, Debug, Default)]
struct AllIds {
    order: Vec<String>,
    set: HashSet<String>,
}

impl AllIds {
    fn from_ids(ids: Vec<String>) -> AllIds {
        let set = ids.iter().cloned().collect();
        AllIds { order: ids, set }
    }

    fn insert(&mut self, doc_id: &str) {
        if self.set.insert(doc_id.to_string()) {
            self.order.push(doc_id.to_string());
        }
    }

    fn remove(&mut self, doc_id: &str) {
        if self.set.remove(doc_id) {
            if let Some(position) = self.order.iter().position(|item| item == doc_id) {
                self.order.remove(position);
            }
        }
    }
}

#[derive(Default)]
struct IndexState {
    columns: HashMap<String, HashMap<String, ColumnIndex>>,
    texts: HashMap<String, Arc<TextIndex>>,
    all_ids: HashMap<String, AllIds>,
    versions: HashMap<String, String>,
    dirty: HashSet<String>,
}

impl IndexState {
    fn indexed_tables(&self) -> Vec<String> {
        let mut tables: HashSet<String> = self.columns.keys().cloned().collect();
        tables.extend(self.texts.keys().cloned());
        let mut tables: Vec<String> = tables.into_iter().collect();
        tables.sort();
        tables
    }
}

#[derive(Clone, Debug, Default)]
struct Plans {
    index: HashMap<String, Vec<String>>,
    order: HashMap<String, Vec<String>>,
    text: HashMap<String, Vec<String>>,
}

// ============================================================ 快照结构

#[derive(Serialize, Deserialize)]
struct SnapshotIndex {
    column: String,
    need_eq: bool,
    need_order: bool,
    values: Vec<(String, Value)>,
}

#[derive(Serialize, Deserialize)]
struct SnapshotText {
    columns: Vec<String>,
    values: Vec<(String, String)>,
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    format: u32,
    engine: String,
    table: String,
    version: String,
    indexes: Vec<SnapshotIndex>,
    text: Option<SnapshotText>,
    all_ids: Vec<String>,
}

/// 后台保存索引用停止信号。
struct SaverSignal {
    stop: AtomicBool,
    interval: Duration,
}

/// 在线备份结果：引擎快照信息加上 blob 统计。
#[derive(Clone, Debug, Default)]
pub struct OnlineBackupInfo {
    pub last_lsn: u64,
    pub checkpoint_lsn: u64,
    pub next_lsn: u64,
    pub segments: usize,
    pub wal_file: String,
    pub documents: u64,
    pub collections: Vec<(String, u64)>,
    pub blob_files: u64,
    pub blob_bytes: u64,
}

struct Inner {
    root: PathBuf,
    options: StoreOptions,
    engine: JsonEngine,
    meta: RwLock<BTreeMap<String, Schema>>,
    indexes: Mutex<IndexState>,
    plans: RwLock<Plans>,
    search: crate::search::SearchIndex,
    warming: Mutex<HashSet<String>>,
    warm_threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
    signal: Arc<SaverSignal>,
    saver_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// 串行化在线备份与 blob 删除/迁移/删表，避免备份复制期间 blob 被清理。
    maintenance: Mutex<()>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.signal.stop.store(true, AtomicOrdering::Release);
        if let Some(handle) = self.saver_thread.lock().take() {
            let _ = handle.join();
        }
        for handle in self.warm_threads.lock().drain(..) {
            let _ = handle.join();
        }
        // 关闭路径不再抛错，尽力保存索引并刷盘
        let _ = self.search.commit_if_pending();
        let _ = self.save_indexes(None);
        let _ = self.engine.close();
    }
}

/// 表级存储门面（线程安全，可 `Clone` 共享）。
#[derive(Clone)]
pub struct JsonEngineStore {
    inner: Arc<Inner>,
}

impl JsonEngineStore {
    // ------------------------------------------------------------ 打开/关闭

    pub fn open(root: impl AsRef<Path>, options: StoreOptions) -> Result<JsonEngineStore, EngineError> {
        let root = root.as_ref();
        fs::create_dir_all(root)?;
        let root = fs::canonicalize(root)?;
        // 旧版 fts_rust 为 JSON 衍生索引（manifest.json / shard-*.json.gz / delta.jsonl），
        // 现已统一由 Tantivy 提供全文检索，启动时清理遗留目录。
        let legacy_fts = root.join(INDEX_ROOT).join("fts_rust");
        if legacy_fts.exists() {
            let _ = fs::remove_dir_all(&legacy_fts);
        }
        let engine = JsonEngine::open(&root, options.engine_config())?;
        let meta = load_meta(&engine)?;
        let signal = Arc::new(SaverSignal {
            stop: AtomicBool::new(false),
            interval: options.index_save_interval,
        });
        let inner = Arc::new(Inner {
            root: root.clone(),
            options,
            engine,
            meta: RwLock::new(meta),
            indexes: Mutex::new(IndexState::default()),
            plans: RwLock::new(Plans::default()),
            search: crate::search::SearchIndex::open(&root)?,
            warming: Mutex::new(HashSet::new()),
            warm_threads: Mutex::new(Vec::new()),
            signal: signal.clone(),
            saver_thread: Mutex::new(None),
            maintenance: Mutex::new(()),
        });
        inner.load_index_snapshots()?;
        let _ = inner.ensure_search_index();
        inner.start_saver(&signal)?;
        Ok(JsonEngineStore { inner })
    }

    pub fn open_default(root: impl AsRef<Path>) -> Result<JsonEngineStore, EngineError> {
        JsonEngineStore::open(root, StoreOptions::default())
    }

    /// 提交待寫入的全文索引（寫隊列每批結尾呼叫一次）。
    pub fn commit_search(&self) -> Result<(), EngineError> {
        self.inner.search.commit_if_pending()
    }

    /// 由主資料全量重建 Tantivy 全文索引。
    pub fn rebuild_search(&self) -> Result<Value, EngineError> {
        self.inner.rebuild_search()
    }

    pub fn root(&self) -> &Path {
        &self.inner.root
    }

    pub fn options(&self) -> &StoreOptions {
        &self.inner.options
    }

    /// 直接访问底层引擎（维护、统计、迁移用）。
    pub fn engine(&self) -> &JsonEngine {
        &self.inner.engine
    }

    /// 在线一致性备份：引擎快照（manifest + segments + WAL）与 blobs 在同一
    /// 维护窗口内复制到 `target`。`target` 必须不存在；调用方负责把该临时目录
    /// 原子改名为正式备份目录。索引快照与 FTS 索引是可重建派生数据，不复制。
    pub fn online_backup_to(&self, target: &Path) -> Result<OnlineBackupInfo, EngineError> {
        let _maintenance = self.inner.maintenance.lock();
        if target.exists() {
            return Err(EngineError::Validation(format!(
                "备份临时目录已存在：{}",
                target.display()
            )));
        }
        let snapshot = self.inner.engine.backup_to(target).map_err(|error| match error {
            EngineError::Io(io) => EngineError::Io(std::io::Error::new(
                io.kind(),
                format!("在线备份引擎快照失败：{io}"),
            )),
            other => other,
        })?;
        let blobs_source = self.inner.root.join(BLOB_ROOT);
        let mut blob_files = 0u64;
        let mut blob_bytes = 0u64;
        if blobs_source.is_dir() {
            copy_blob_tree(
                &blobs_source,
                &target.join(BLOB_ROOT),
                &mut blob_files,
                &mut blob_bytes,
            )?;
        }
        crate::files::fsync_dir(target);
        Ok(OnlineBackupInfo {
            last_lsn: snapshot.last_lsn,
            checkpoint_lsn: snapshot.checkpoint_lsn,
            next_lsn: snapshot.next_lsn,
            segments: snapshot.segments,
            wal_file: snapshot.wal_file,
            documents: snapshot.documents,
            collections: snapshot.collections,
            blob_files,
            blob_bytes,
        })
    }

    // ------------------------------------------------------------ 表结构

    pub fn create_table(
        &self,
        table: &str,
        columns: &[String],
        unique_columns: &[String],
    ) -> Result<Value, EngineError> {
        self.inner.create_table(table, columns, unique_columns)
    }

    pub fn add_column(&self, table: &str, column: &str) -> Result<Value, EngineError> {
        self.inner.add_column(table, column)
    }

    pub fn set_unique_columns(&self, table: &str, columns: &[String]) -> Result<Value, EngineError> {
        self.inner.set_unique_columns(table, columns)
    }

    pub fn create_index(&self, table: &str, column: &str, order: bool) -> Result<Value, EngineError> {
        self.inner.create_index(table, column, order)
    }

    pub fn list_indexes(&self, table: &str) -> Result<Value, EngineError> {
        self.inner.list_indexes(table)
    }

    pub fn column_names(&self, table: &str) -> Result<Vec<String>, EngineError> {
        self.inner.require_schema(table).map(|schema| schema.columns)
    }

    pub fn read_table(&self, table: &str) -> Result<Value, EngineError> {
        self.inner.read_table(table)
    }

    pub fn list_tables(&self) -> Vec<String> {
        self.inner.meta.read().keys().cloned().collect()
    }

    pub fn has_table(&self, table: &str) -> bool {
        self.inner.meta.read().contains_key(table)
    }

    pub fn drop_table(&self, table: &str) -> Result<bool, EngineError> {
        self.inner.drop_table(table)
    }

    pub fn table_size(&self, table: &str) -> Result<usize, EngineError> {
        let table = Inner::validate_table(table)?;
        self.inner.engine.count(&table)
    }

    // ------------------------------------------------------------ 文档

    pub fn insert(&self, table: &str, document: Value) -> Result<Value, EngineError> {
        self.inner.insert(table, document)
    }

    pub fn get(
        &self,
        table: &str,
        record_id: &str,
        resolve_blobs: bool,
    ) -> Result<Option<Value>, EngineError> {
        self.inner.get(table, record_id, resolve_blobs)
    }

    pub fn update(
        &self,
        table: &str,
        record_id: &str,
        changes: Value,
    ) -> Result<Option<Value>, EngineError> {
        self.inner.update(table, record_id, changes)
    }

    pub fn delete(&self, table: &str, record_id: &str) -> Result<bool, EngineError> {
        self.inner.delete(table, record_id)
    }

    pub fn delete_many(&self, table: &str, query: Option<&Value>) -> Result<usize, EngineError> {
        self.inner.delete_many(table, query)
    }

    /// 原子批次寫入：所有操作在同一個引擎事務中提交，任一操作驗證失敗則全部不寫入。
    pub fn apply_batch(&self, ops: &[BatchOp]) -> Result<Vec<Value>, EngineError> {
        self.inner.apply_batch(ops)
    }

    // ------------------------------------------------------------ 查询

    #[allow(clippy::too_many_arguments)]
    pub fn find(
        &self,
        table: &str,
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
    ) -> Result<Vec<Value>, EngineError> {
        self.inner
            .find(table, query, sort_by, reverse, limit, offset, resolve_blobs, None, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn find_cursor(
        &self,
        table: &str,
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
        cursor: Option<&str>,
    ) -> Result<Vec<Value>, EngineError> {
        self.inner
            .find(table, query, sort_by, reverse, limit, offset, resolve_blobs, None, cursor)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn find_projected(
        &self,
        table: &str,
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
        fields: &[String],
    ) -> Result<Vec<Value>, EngineError> {
        self.inner.find(
            table,
            query,
            sort_by,
            reverse,
            limit,
            offset,
            resolve_blobs,
            Some(fields),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn find_projected_cursor(
        &self,
        table: &str,
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
        fields: &[String],
        cursor: Option<&str>,
    ) -> Result<Vec<Value>, EngineError> {
        self.inner.find(
            table,
            query,
            sort_by,
            reverse,
            limit,
            offset,
            resolve_blobs,
            Some(fields),
            cursor,
        )
    }

    pub fn find_one(
        &self,
        table: &str,
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        resolve_blobs: bool,
    ) -> Result<Option<Value>, EngineError> {
        let records = self.find(table, query, sort_by, reverse, Some(1), 0, resolve_blobs)?;
        Ok(records.into_iter().next())
    }

    pub fn count(&self, table: &str, query: Option<&Value>) -> Result<usize, EngineError> {
        self.inner.count(table, query)
    }

    pub fn aggregate(
        &self,
        table: &str,
        column: &str,
        op: &str,
        query: Option<&Value>,
    ) -> Result<Value, EngineError> {
        self.inner.aggregate(table, column, op, query)
    }

    pub fn group_aggregate(
        &self,
        table: &str,
        group_column: &str,
        value_column: &str,
        op: &str,
        query: Option<&Value>,
    ) -> Result<Value, EngineError> {
        self.inner
            .group_aggregate(table, group_column, value_column, op, query)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search_text(
        &self,
        table: &str,
        keyword: &str,
        columns: &[String],
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
    ) -> Result<(usize, Vec<Value>), EngineError> {
        self.inner.search_text(
            table,
            keyword,
            columns,
            query,
            sort_by,
            reverse,
            limit,
            offset,
            resolve_blobs,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search_text_cursor(
        &self,
        table: &str,
        keyword: &str,
        columns: &[String],
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
        cursor: Option<&str>,
    ) -> Result<(usize, Vec<Value>), EngineError> {
        self.inner.search_text(
            table,
            keyword,
            columns,
            query,
            sort_by,
            reverse,
            limit,
            offset,
            resolve_blobs,
            None,
            cursor,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search_text_projected(
        &self,
        table: &str,
        keyword: &str,
        columns: &[String],
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
        fields: &[String],
    ) -> Result<(usize, Vec<Value>), EngineError> {
        self.inner.search_text(
            table,
            keyword,
            columns,
            query,
            sort_by,
            reverse,
            limit,
            offset,
            resolve_blobs,
            Some(fields),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search_text_projected_cursor(
        &self,
        table: &str,
        keyword: &str,
        columns: &[String],
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
        fields: &[String],
        cursor: Option<&str>,
    ) -> Result<(usize, Vec<Value>), EngineError> {
        self.inner.search_text(
            table,
            keyword,
            columns,
            query,
            sort_by,
            reverse,
            limit,
            offset,
            resolve_blobs,
            Some(fields),
            cursor,
        )
    }

    // ------------------------------------------------------------ blob

    pub fn read_blob(
        &self,
        table: &str,
        record_id: &str,
        column: &str,
    ) -> Result<Option<Value>, EngineError> {
        self.inner.read_blob(table, record_id, column)
    }

    pub fn blob_stats(&self, table: &str) -> Result<Value, EngineError> {
        self.inner.blob_stats(table)
    }

    pub fn gc_blobs(&self, table: Option<&str>) -> Result<usize, EngineError> {
        self.inner.gc_blobs(table)
    }

    pub fn migrate_blobs(&self, table: Option<&str>) -> Result<usize, EngineError> {
        self.inner.migrate_blobs(table)
    }

    // ------------------------------------------------------------ 索引计划/预热

    pub fn set_index_plan(&self, table: &str, columns: &[String]) {
        self.inner
            .plans
            .write()
            .index
            .insert(table.to_string(), clean_columns(columns));
    }

    pub fn set_order_plan(&self, table: &str, columns: &[String]) {
        self.inner
            .plans
            .write()
            .order
            .insert(table.to_string(), clean_columns(columns));
    }

    /// 更新表的全文檢索欄位計畫；回傳是否有變更（變更後需重建 Tantivy 索引）。
    pub fn set_text_plan(&self, table: &str, columns: &[String]) -> bool {
        let clean = clean_columns(columns);
        let mut plans = self.inner.plans.write();
        let changed = plans
            .text
            .get(table)
            .map(|current| current != &clean)
            .unwrap_or(true);
        plans.text.insert(table.to_string(), clean);
        changed
    }

    pub fn start_warmup(&self, background: bool) {
        self.inner.start_warmup(background);
    }

    pub fn wait_warmup(&self, timeout: Option<Duration>) {
        self.inner.wait_warmup(timeout);
    }

    // ------------------------------------------------------------ 维护

    pub fn flush(&self) -> Result<usize, EngineError> {
        self.inner.engine.flush()
    }

    pub fn clear_cache(&self) {
        self.inner.engine.clear_cache();
    }

    pub fn cache_stats(&self) -> CacheStats {
        self.inner.engine.cache_stats()
    }

    pub fn stats(&self) -> Result<EngineStats, EngineError> {
        self.inner.engine.stats()
    }

    pub fn reload(&self) -> Result<(), EngineError> {
        self.inner.reload()
    }

    pub fn save_indexes(&self) -> Result<(), EngineError> {
        self.inner.save_indexes(None)
    }

    pub fn close(&self) -> Result<(), EngineError> {
        self.inner.close()
    }
}

fn clean_columns(columns: &[String]) -> Vec<String> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut result = Vec::new();
    for column in columns {
        let column = column.trim();
        if column.is_empty() || !seen.insert(column.to_string()) {
            continue;
        }
        result.push(column.to_string());
    }
    result
}

fn load_meta(engine: &JsonEngine) -> Result<BTreeMap<String, Schema>, EngineError> {
    let mut meta = BTreeMap::new();
    for (table, document) in engine.scan_all(META_COLLECTION)? {
        if document.is_object() {
            meta.insert(table.clone(), Schema::from_value(&table, &document));
        }
    }
    Ok(meta)
}

fn normalize_query(query: Option<&Value>) -> Result<Vec<(String, Value)>, EngineError> {
    match query {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Object(pairs)) => Ok(pairs.clone()),
        Some(_) => Err(EngineError::Validation("查询条件必须是对象".into())),
    }
}

fn validate_find_args(
    schema: &Schema,
    query: &[(String, Value)],
    sort_by: Option<&str>,
) -> Result<(), EngineError> {
    let columns: HashSet<&str> = schema.columns.iter().map(|item| item.as_str()).collect();
    let mut unknown: Vec<&str> = query
        .iter()
        .map(|(column, _)| column.as_str())
        .filter(|column| !columns.contains(column))
        .collect();
    if !unknown.is_empty() {
        unknown.sort();
        return Err(EngineError::Validation(format!(
            "查询列不存在：{unknown:?}"
        )));
    }
    if let Some(column) = sort_by {
        if !columns.contains(column) {
            return Err(EngineError::Validation(format!("排序列不存在：{column}")));
        }
    }
    Ok(())
}

fn candidate_ids(
    state: &mut IndexState,
    table: &str,
    query: &[(String, Value)],
) -> Result<HashSet<String>, EngineError> {
    let mut candidate: Option<HashSet<String>> = None;
    let mut range_reductions: Vec<HashSet<String>> = Vec::new();
    if !state.columns.contains_key(table) {
        return Ok(state
            .all_ids
            .get(table)
            .map(|ids| ids.set.clone())
            .unwrap_or_default());
    }
    {
        let Some(indexes) = state.columns.get_mut(table) else {
            return Ok(HashSet::new());
        };
        for (column, cond) in query {
            let Some(index) = indexes.get_mut(column) else {
                continue;
            };
            if let Some(reduction) = index.range_candidates(cond) {
                range_reductions.push(reduction);
                continue;
            }
            if !index.need_eq {
                continue;
            }
            let Some(eq) = index.eq.as_ref() else {
                continue;
            };
            let reduction: Option<HashSet<String>> = match cond {
                Value::Object(ops) if ops.len() == 1 => match ops[0].0.as_str() {
                    "$eq" => Some(
                        eq.get(&unique_key(&ops[0].1))
                            .cloned()
                            .unwrap_or_default(),
                    ),
                    "$in" => match ops[0].1.as_array() {
                        Some(items) => {
                            let mut union: HashSet<String> = HashSet::new();
                            for item in items {
                                if let Some(bucket) = eq.get(&unique_key(item)) {
                                    union.extend(bucket.iter().cloned());
                                }
                            }
                            Some(union)
                        }
                        None => None,
                    },
                    _ => None,
                },
                Value::Object(_) => None,
                other => Some(eq.get(&unique_key(other)).cloned().unwrap_or_default()),
            };
            if let Some(reduction) = reduction {
                candidate = Some(match candidate {
                    Some(current) => current.intersection(&reduction).cloned().collect(),
                    None => reduction,
                });
            }
        }
        for reduction in range_reductions {
            candidate = Some(match candidate {
                Some(current) => current.intersection(&reduction).cloned().collect(),
                None => reduction,
            });
        }
    }
    let mut candidate = candidate.unwrap_or_else(|| {
        state
            .all_ids
            .get(table)
            .map(|ids| ids.set.clone())
            .unwrap_or_default()
    });
    if let Some(indexes) = state.columns.get(table) {
        for (column, cond) in query {
            let Some(index) = indexes.get(column) else {
                continue;
            };
            let mut filtered = HashSet::with_capacity(candidate.len());
            for doc_id in candidate {
                if index.matches(&doc_id, cond)? {
                    filtered.insert(doc_id);
                }
            }
            candidate = filtered;
        }
    }
    Ok(candidate)
}

fn page_ids(
    state: &mut IndexState,
    table: &str,
    candidate: &HashSet<String>,
    sort_by: Option<&str>,
    reverse: bool,
    offset: usize,
    limit: Option<usize>,
    cursor: Option<(SortKey, String)>,
) -> Result<Vec<String>, EngineError> {
    if let Some(limit) = limit {
        if limit == 0 {
            return Ok(Vec::new());
        }
    }
    let mut page: Vec<String> = Vec::new();
    if let Some(column) = sort_by {
        let index = state
            .columns
            .get_mut(table)
            .and_then(|columns| columns.get_mut(column))
            .ok_or_else(|| EngineError::Validation(format!("排序列不存在：{column}")))?;
        index.ensure_order();
        let ordered = index
            .ordered
            .as_ref()
            .ok_or_else(|| EngineError::Internal("排序列索引缺失".into()))?;
        let mut skipped = if cursor.is_some() { 0 } else { offset };
        let mut reached = false;
        let mut take = |doc_id: &str, skipped: &mut usize, page: &mut Vec<String>| -> bool {
            if !candidate.contains(doc_id) {
                return false;
            }
            if *skipped > 0 {
                *skipped -= 1;
                return false;
            }
            page.push(doc_id.to_string());
            limit.map(|value| page.len() >= value).unwrap_or(false)
        };
        if reverse {
            for (key, ids) in ordered.iter().rev() {
                let same_as_cursor = if let Some((cursor_key, cursor_id)) = &cursor {
                    match key.cmp(cursor_key) {
                        std::cmp::Ordering::Greater => continue,
                        std::cmp::Ordering::Equal => Some(cursor_id.as_str()),
                        std::cmp::Ordering::Less => None,
                    }
                } else {
                    None
                };
                for doc_id in ids.iter().rev() {
                    if let Some(cursor_id) = same_as_cursor {
                        if doc_id.as_str() >= cursor_id {
                            continue;
                        }
                    }
                    if take(doc_id, &mut skipped, &mut page) {
                        reached = true;
                        break;
                    }
                }
                if reached {
                    break;
                }
            }
        } else {
            for (key, ids) in ordered.iter() {
                let same_as_cursor = if let Some((cursor_key, cursor_id)) = &cursor {
                    match key.cmp(cursor_key) {
                        std::cmp::Ordering::Less => continue,
                        std::cmp::Ordering::Equal => Some(cursor_id.as_str()),
                        std::cmp::Ordering::Greater => None,
                    }
                } else {
                    None
                };
                for doc_id in ids.iter() {
                    if let Some(cursor_id) = same_as_cursor {
                        if doc_id.as_str() <= cursor_id {
                            continue;
                        }
                    }
                    if take(doc_id, &mut skipped, &mut page) {
                        reached = true;
                        break;
                    }
                }
                if reached {
                    break;
                }
            }
        }
        return Ok(page);
    }
    if let Some(ids) = state.all_ids.get(table) {
        let mut skipped = 0usize;
        let entries: Box<dyn Iterator<Item = &String>> = if reverse {
            Box::new(ids.order.iter().rev())
        } else {
            Box::new(ids.order.iter())
        };
        for doc_id in entries {
            if !candidate.contains(doc_id) {
                continue;
            }
            if skipped < offset {
                skipped += 1;
                continue;
            }
            page.push(doc_id.clone());
            if let Some(limit) = limit {
                if page.len() >= limit {
                    break;
                }
            }
        }
    }
    Ok(page)
}

/// 复制 blob 目录树；跳过正在写入的 `.tmp` 临时文件，其余文件落盘并计数。
fn copy_blob_tree(
    source: &Path,
    target: &Path,
    files: &mut u64,
    bytes: &mut u64,
) -> Result<(), EngineError> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name();
        let text = name.to_string_lossy();
        if text.ends_with(".tmp") {
            continue;
        }
        let from = entry.path();
        let to = target.join(&name);
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            copy_blob_tree(&from, &to, files, bytes)?;
        } else if file_type.is_file() {
            // Blob 文件名為 UUID、內容不可變，可安全硬連結；跨裝置時回退複製
            let copied = link_or_copy_file(&from, &to)?;
            *files += 1;
            *bytes += copied;
        }
    }
    crate::files::fsync_dir(target);
    Ok(())
}

fn aggregate_values(values: &[Value], op: &str) -> Value {
    match op {
        "count" => Value::Int(values.len() as i128),
        "min" | "max" => {
            let mut best: Option<&Value> = None;
            for value in values {
                match best {
                    None => best = Some(value),
                    Some(current) => {
                        let ordering = sort_key(Some(value)).cmp(&sort_key(Some(current)));
                        let better = if op == "min" {
                            ordering.is_lt()
                        } else {
                            ordering.is_gt()
                        };
                        if better {
                            best = Some(value);
                        }
                    }
                }
            }
            best.cloned().unwrap_or(Value::Null)
        }
        _ => {
            let numeric: Vec<&Value> = values
                .iter()
                .filter(|value| {
                    matches!(
                        value,
                        Value::Int(_) | Value::Float(_) | Value::Decimal(_)
                    )
                })
                .collect();
            if numeric.is_empty() {
                let has_decimal = values.iter().any(|value| matches!(value, Value::Decimal(_)));
                return if has_decimal {
                    Value::Decimal("0".to_string())
                } else {
                    Value::Int(0)
                };
            }
            let use_decimal = numeric
                .iter()
                .any(|value| matches!(value, Value::Decimal(_)));
            if use_decimal {
                let mut total = Decimal::ZERO;
                for value in &numeric {
                    total += value_to_decimal(value);
                }
                if op == "sum" {
                    Value::Decimal(total.to_string())
                } else {
                    let count = Decimal::from(numeric.len() as i64);
                    Value::Decimal((total / count).to_string())
                }
            } else {
                let has_float = numeric.iter().any(|value| matches!(value, Value::Float(_)));
                if has_float || op == "avg" {
                    let total: f64 = numeric
                        .iter()
                        .map(|value| value.as_f64().unwrap_or(0.0))
                        .sum();
                    if op == "sum" {
                        Value::Float(total)
                    } else {
                        Value::Float(total / numeric.len() as f64)
                    }
                } else {
                    let total: i128 = numeric.iter().filter_map(|value| value.as_i128()).sum();
                    Value::Int(total)
                }
            }
        }
    }
}

fn value_to_decimal(value: &Value) -> Decimal {
    match value {
        Value::Int(item) => Decimal::from_str(&item.to_string()).unwrap_or(Decimal::ZERO),
        Value::Float(item) => Decimal::from_str(&format!("{item}")).unwrap_or(Decimal::ZERO),
        Value::Decimal(item) => Decimal::from_str(item).unwrap_or(Decimal::ZERO),
        _ => Decimal::ZERO,
    }
}

fn group_key_text(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(item) => item.to_string(),
        Value::Int(item) => item.to_string(),
        Value::Float(item) => format!("{item}"),
        Value::Str(item) => item.clone(),
        Value::Decimal(item) | Value::DateTime(item) | Value::Date(item) | Value::Uuid(item) => {
            item.clone()
        }
        other => canonical_json(other),
    }
}

fn blob_name(value: &Value) -> Option<&str> {
    let Value::Object(pairs) = value else {
        return None;
    };
    if pairs.len() != 1 || pairs[0].0 != "$blob" {
        return None;
    }
    if let Value::Str(name) = &pairs[0].1 {
        return Some(name);
    }
    None
}

fn id_text(value: &Value) -> Option<String> {
    match value {
        Value::Str(text) => Some(text.clone()),
        Value::Int(item) => Some(item.to_string()),
        Value::Float(item) => Some(format!("{item}")),
        Value::Bool(item) => Some(if *item {
            "True".to_string()
        } else {
            "False".to_string()
        }),
        Value::Decimal(text) | Value::DateTime(text) | Value::Date(text) | Value::Uuid(text) => {
            Some(text.clone())
        }
        _ => None,
    }
}

// ============================================================ 内部实现

impl Inner {
    fn start_saver(self: &Arc<Self>, signal: &Arc<SaverSignal>) -> Result<(), EngineError> {
        let signal = signal.clone();
        let weak: Weak<Inner> = Arc::downgrade(self);
        let handle = std::thread::Builder::new()
            .name("jsonlite-rs-index-saver".into())
            .spawn(move || loop {
                if signal.stop.load(AtomicOrdering::Acquire) {
                    return;
                }
                // 分片睡眠，保证 close() 能快速退出
                let mut waited = Duration::ZERO;
                let slice = Duration::from_millis(100);
                while waited < signal.interval {
                    if signal.stop.load(AtomicOrdering::Acquire) {
                        return;
                    }
                    std::thread::sleep(slice);
                    waited += slice;
                }
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                let dirty: Vec<String> = {
                    let state = inner.indexes.lock();
                    state.dirty.iter().cloned().collect()
                };
                for table in dirty {
                    let _ = inner.save_indexes(Some(&table));
                }
            })
            .map_err(|error| EngineError::Internal(format!("索引保存线程启动失败：{error}")))?;
        *self.saver_thread.lock() = Some(handle);
        Ok(())
    }

    // ------------------------------------------------------------ 元数据

    fn schema_or_none(&self, table: &str) -> Option<Schema> {
        self.meta.read().get(table).cloned()
    }

    fn require_schema(&self, table: &str) -> Result<Schema, EngineError> {
        self.schema_or_none(table)
            .ok_or_else(|| EngineError::Validation(format!("表不存在：{table}")))
    }

    fn validate_table(table: &str) -> Result<String, EngineError> {
        let table = table.trim();
        let count = table.chars().count();
        if count == 0
            || count > 64
            || table
                .chars()
                .any(|ch| ch.is_whitespace() || ch == '/' || ch == '\\' || ch == '\0')
        {
            return Err(EngineError::Validation(
                "表名只能包含非空白字符，长度 1-64".into(),
            ));
        }
        if matches!(table, META_COLLECTION | "segments" | "wal" | "manifest") {
            return Err(EngineError::Validation(format!("保留表名：{table}")));
        }
        Ok(table.to_string())
    }

    fn write_meta(&self, schema: &Schema) -> Result<(), EngineError> {
        self.engine
            .put(META_COLLECTION, &schema.table, schema.to_value())?;
        self.meta.write().insert(schema.table.clone(), schema.clone());
        Ok(())
    }

    // ------------------------------------------------------------ 表结构

    fn create_table(
        &self,
        table: &str,
        columns: &[String],
        unique_columns: &[String],
    ) -> Result<Value, EngineError> {
        let table = Self::validate_table(table)?;
        let columns = clean_columns(columns);
        let unique = clean_columns(unique_columns);
        let known: HashSet<&str> = columns.iter().map(|item| item.as_str()).collect();
        let mut unknown: Vec<&str> = unique
            .iter()
            .map(|item| item.as_str())
            .filter(|item| !known.contains(item))
            .collect();
        if !unknown.is_empty() {
            unknown.sort();
            return Err(EngineError::Validation(format!(
                "唯一字段不属于表列：{unknown:?}"
            )));
        }
        if self.meta.read().contains_key(&table) {
            if !unique.is_empty() {
                self.set_unique_columns(&table, &unique)?;
            }
            return self.read_table(&table);
        }
        let schema = Schema {
            table: table.clone(),
            columns,
            unique_columns: unique,
            hash: Vec::new(),
            order: Vec::new(),
        };
        self.write_meta(&schema)?;
        self.read_table(&table)
    }

    fn add_column(&self, table: &str, column: &str) -> Result<Value, EngineError> {
        let table = Self::validate_table(table)?;
        let mut schema = self.require_schema(&table)?;
        let column = column.trim().to_string();
        if column.is_empty() {
            return Err(EngineError::Validation("列名不能为空".into()));
        }
        if !schema.columns.contains(&column) {
            schema.columns.push(column);
            self.write_meta(&schema)?;
        }
        self.read_table(&table)
    }

    fn set_unique_columns(&self, table: &str, columns: &[String]) -> Result<Value, EngineError> {
        let table = Self::validate_table(table)?;
        let mut schema = self.require_schema(&table)?;
        let unique = clean_columns(columns);
        let known: HashSet<&str> = schema.columns.iter().map(|item| item.as_str()).collect();
        let mut unknown: Vec<&str> = unique
            .iter()
            .map(|item| item.as_str())
            .filter(|item| !known.contains(item))
            .collect();
        if !unknown.is_empty() {
            unknown.sort();
            return Err(EngineError::Validation(format!(
                "唯一字段不属于表列：{unknown:?}"
            )));
        }
        self.check_unique_existing(&table, &unique)?;
        schema.unique_columns = unique;
        self.write_meta(&schema)?;
        self.read_table(&table)
    }

    fn check_unique_existing(&self, table: &str, columns: &[String]) -> Result<(), EngineError> {
        for column in columns {
            let mut seen: HashSet<String> = HashSet::new();
            for (_, document) in self.engine.scan_all(table)? {
                let Some(value) = document.get(column) else {
                    continue;
                };
                if !seen.insert(unique_key(value)) {
                    return Err(EngineError::Validation(format!(
                        "字段 {column} 的值重复：{value}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn create_index(&self, table: &str, column: &str, order: bool) -> Result<Value, EngineError> {
        let table = Self::validate_table(table)?;
        let mut schema = self.require_schema(&table)?;
        let column = column.trim().to_string();
        if !schema.columns.contains(&column) {
            return Err(EngineError::Validation(format!("列不存在：{column}")));
        }
        if !schema.hash.contains(&column) {
            schema.hash.push(column.clone());
        }
        if order && !schema.order.contains(&column) {
            schema.order.push(column.clone());
        }
        self.write_meta(&schema)?;
        let kind = if order { "hash+order" } else { "hash" };
        Ok(Value::Object(vec![
            ("table".into(), Value::Str(table)),
            ("column".into(), Value::Str(column)),
            ("type".into(), Value::Str(kind.to_string())),
        ]))
    }

    fn list_indexes(&self, table: &str) -> Result<Value, EngineError> {
        let schema = self.require_schema(table)?;
        let mut counts: HashMap<String, usize> = HashMap::new();
        let union: HashSet<&String> = schema.hash.iter().chain(schema.order.iter()).collect();
        if !union.is_empty() {
            for (_, document) in self.engine.scan_all(table)? {
                for column in &union {
                    if document.get(column).is_some() {
                        *counts.entry((*column).clone()).or_insert(0) += 1;
                    }
                }
            }
        }
        let build = |columns: &[String]| {
            Value::Object(
                columns
                    .iter()
                    .map(|column| {
                        (
                            column.clone(),
                            Value::Int(counts.get(column).copied().unwrap_or(0) as i128),
                        )
                    })
                    .collect(),
            )
        };
        Ok(Value::Object(vec![
            ("hash".into(), build(&schema.hash)),
            ("order".into(), build(&schema.order)),
        ]))
    }

    fn read_table(&self, table: &str) -> Result<Value, EngineError> {
        let schema = self.require_schema(table)?;
        let count = self.engine.count(table)?;
        let indexed = Value::Object(vec![
            (
                "hash".into(),
                Value::Array(schema.hash.iter().cloned().map(Value::Str).collect()),
            ),
            (
                "order".into(),
                Value::Array(schema.order.iter().cloned().map(Value::Str).collect()),
            ),
        ]);
        Ok(Value::Object(vec![
            ("table".into(), Value::Str(schema.table.clone())),
            (
                "columns".into(),
                Value::Array(schema.columns.iter().cloned().map(Value::Str).collect()),
            ),
            (
                "unique_columns".into(),
                Value::Array(
                    schema
                        .unique_columns
                        .iter()
                        .cloned()
                        .map(Value::Str)
                        .collect(),
                ),
            ),
            ("count".into(), Value::Int(count as i128)),
            ("indexed_columns".into(), indexed),
            ("blob_columns".into(), self.blob_columns(table)?),
        ]))
    }

    fn drop_table(&self, table: &str) -> Result<bool, EngineError> {
        let table = Self::validate_table(table)?;
        if !self.meta.read().contains_key(&table) {
            return Ok(false);
        }
        // 与在线备份互斥：避免备份快照仍引用该表文档时 blob 目录被删。
        let _maintenance = self.maintenance.lock();
        loop {
            let page = self.engine.scan(&table, 1000, 0)?;
            if page.is_empty() {
                break;
            }
            let mut transaction = self.engine.transaction()?;
            for (doc_id, _) in &page {
                transaction.delete(&table, doc_id)?;
            }
            transaction.commit()?;
        }
        let mut transaction = self.engine.transaction()?;
        transaction.delete(META_COLLECTION, &table)?;
        transaction.commit()?;
        self.meta.write().remove(&table);
        self.drop_indexes(&table);
        let _ = fs::remove_file(self.index_file(&table));
        let _ = fs::remove_dir_all(self.root.join(BLOB_ROOT).join(&table));
        Ok(true)
    }

    // ------------------------------------------------------------ 文档

    fn prepare_for_write(
        &self,
        table: &str,
        mut document: Value,
        existing_id: Option<&str>,
    ) -> Result<Value, EngineError> {
        let schema = self.require_schema(table)?;
        let allowed: HashSet<&str> = schema.columns.iter().map(|item| item.as_str()).collect();
        let mut unknown: Vec<String> = Vec::new();
        if let Some(pairs) = document.as_object() {
            for (column, _) in pairs {
                if column != "_id" && !allowed.contains(column.as_str()) {
                    unknown.push(column.clone());
                }
            }
        }
        if !unknown.is_empty() {
            unknown.sort();
            return Err(EngineError::Validation(format!("未知列：{unknown:?}")));
        }
        let doc_id = document
            .get("_id")
            .and_then(id_text)
            .or_else(|| existing_id.map(str::to_string))
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        if let Some(existing) = existing_id {
            if doc_id != existing {
                return Err(EngineError::Validation("_id 不可修改".into()));
            }
        }
        document.insert("_id", Value::Str(doc_id));
        self.externalize(table, &mut document, &schema)?;
        Ok(document)
    }

    fn check_unique(
        &self,
        table: &str,
        document: &Value,
        exclude_id: Option<&str>,
    ) -> Result<(), EngineError> {
        let schema = self.require_schema(table)?;
        for column in &schema.unique_columns {
            let Some(value) = document.get(column) else {
                continue;
            };
            let target = unique_key(value);
            for (doc_id, other) in self.engine.scan_all(table)? {
                if Some(doc_id.as_str()) == exclude_id {
                    continue;
                }
                let Some(other_value) = other.get(column) else {
                    continue;
                };
                if unique_key(other_value) == target {
                    return Err(EngineError::Validation(format!(
                        "字段 {column} 的值重复：{value}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn insert(&self, table: &str, document: Value) -> Result<Value, EngineError> {
        let table = Self::validate_table(table)?;
        self.require_schema(&table)?;
        if !document.is_object() {
            return Err(EngineError::Validation("记录必须是 JSON 对象".into()));
        }
        let mut document = document;
        let doc_id = document
            .get("_id")
            .and_then(id_text)
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        document.insert("_id", Value::Str(doc_id.clone()));
        if self.engine.exists(&table, &doc_id)? {
            return Err(EngineError::Validation(format!("记录已存在：{doc_id}")));
        }
        self.check_unique(&table, &document, None)?;
        let document = self.prepare_for_write(&table, document, None)?;
        self.engine.put(&table, &doc_id, document.clone())?;
        self.index_add(&table, &doc_id, &document)?;
        let mut search_doc = document.clone();
        let _ = self.resolve_record(&table, &mut search_doc);
        let search_columns = self.plans.read().text.get(&table).cloned();
        let _ = self
            .search
            .upsert(&table, &doc_id, &search_doc, search_columns.as_deref());
        Ok(document)
    }

    fn get(
        &self,
        table: &str,
        record_id: &str,
        resolve_blobs: bool,
    ) -> Result<Option<Value>, EngineError> {
        if record_id.is_empty() || !self.meta.read().contains_key(table) {
            return Ok(None);
        }
        let Some(mut document) = self.engine.get(table, record_id)? else {
            return Ok(None);
        };
        if document.get("_id").is_none() {
            document.insert("_id", Value::Str(record_id.to_string()));
        }
        if resolve_blobs {
            self.resolve_record(table, &mut document)?;
        }
        Ok(Some(document))
    }

    fn update(
        &self,
        table: &str,
        record_id: &str,
        changes: Value,
    ) -> Result<Option<Value>, EngineError> {
        if record_id.is_empty() || !self.meta.read().contains_key(table) {
            return Ok(None);
        }
        if !changes.is_object() {
            return Err(EngineError::Validation("changes 必须是 JSON 对象".into()));
        }
        let Some(existing) = self.engine.get(table, record_id)? else {
            return Ok(None);
        };
        let schema = self.require_schema(table)?;
        let allowed: HashSet<&str> = schema.columns.iter().map(|item| item.as_str()).collect();
        let mut unknown: Vec<String> = Vec::new();
        if let Some(pairs) = changes.as_object() {
            for (column, _) in pairs {
                if column != "_id" && !allowed.contains(column.as_str()) {
                    unknown.push(column.clone());
                }
            }
        }
        if !unknown.is_empty() {
            unknown.sort();
            return Err(EngineError::Validation(format!("未知列：{unknown:?}")));
        }
        let mut merged = existing;
        if let Some(pairs) = changes.as_object() {
            for (column, value) in pairs {
                merged.insert(column.clone(), value.clone());
            }
        }
        merged.insert("_id", Value::Str(record_id.to_string()));
        self.check_unique(&table, &merged, Some(record_id))?;
        let merged = self.prepare_for_write(&table, merged, Some(record_id))?;
        self.engine.put(table, record_id, merged.clone())?;
        self.index_update(table, record_id, &merged)?;
        let mut search_doc = merged.clone();
        let _ = self.resolve_record(table, &mut search_doc);
        let search_columns = self.plans.read().text.get(table).cloned();
        let _ = self
            .search
            .upsert(table, record_id, &search_doc, search_columns.as_deref());
        Ok(Some(merged))
    }

    fn check_unique_staged(
        &self,
        table: &str,
        document: &Value,
        exclude_id: Option<&str>,
        staged: &HashMap<(String, String), Option<Value>>,
    ) -> Result<(), EngineError> {
        let schema = self.require_schema(table)?;
        if schema.unique_columns.is_empty() {
            return Ok(());
        }
        for column in &schema.unique_columns {
            let Some(value) = document.get(column) else {
                continue;
            };
            let target = unique_key(value);
            for (doc_id, other) in self.engine.scan_all(table)? {
                if staged.contains_key(&(table.to_string(), doc_id.clone())) {
                    continue;
                }
                if Some(doc_id.as_str()) == exclude_id {
                    continue;
                }
                let Some(other_value) = other.get(column) else {
                    continue;
                };
                if unique_key(other_value) == target {
                    return Err(EngineError::Validation(format!(
                        "字段 {column} 的值重复：{value}"
                    )));
                }
            }
            for ((staged_table, staged_id), other) in staged {
                if staged_table != table || Some(staged_id.as_str()) == exclude_id {
                    continue;
                }
                let Some(other) = other else {
                    continue;
                };
                let Some(other_value) = other.get(column) else {
                    continue;
                };
                if unique_key(other_value) == target {
                    return Err(EngineError::Validation(format!(
                        "字段 {column} 的值重复：{value}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn apply_batch(&self, ops: &[BatchOp]) -> Result<Vec<Value>, EngineError> {
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let mut staged: HashMap<(String, String), Option<Value>> = HashMap::new();
        let mut results: Vec<Value> = Vec::with_capacity(ops.len());
        for op in ops {
            match op {
                BatchOp::Insert { table, document } => {
                    let table = Self::validate_table(table)?;
                    self.require_schema(&table)?;
                    if !document.is_object() {
                        return Err(EngineError::Validation("记录必须是 JSON 对象".into()));
                    }
                    let mut document = document.clone();
                    let doc_id = document
                        .get("_id")
                        .and_then(id_text)
                        .unwrap_or_else(|| Uuid::new_v4().to_string());
                    document.insert("_id", Value::Str(doc_id.clone()));
                    let key = (table.clone(), doc_id.clone());
                    let exists = match staged.get(&key) {
                        Some(Some(_)) => true,
                        Some(None) => false,
                        None => self.engine.exists(&table, &doc_id)?,
                    };
                    if exists {
                        return Err(EngineError::Validation(format!("记录已存在：{doc_id}")));
                    }
                    self.check_unique_staged(&table, &document, None, &staged)?;
                    let prepared = self.prepare_for_write(&table, document, None)?;
                    staged.insert(key, Some(prepared.clone()));
                    results.push(Value::Object(vec![
                        ("op".into(), Value::Str("insert".into())),
                        ("table".into(), Value::Str(table)),
                        ("id".into(), Value::Str(doc_id)),
                        ("document".into(), prepared),
                    ]));
                }
                BatchOp::Update { table, id, changes } => {
                    let table = Self::validate_table(table)?;
                    self.require_schema(&table)?;
                    if !changes.is_object() {
                        return Err(EngineError::Validation("changes 必须是 JSON 对象".into()));
                    }
                    let key = (table.clone(), id.clone());
                    let mut existing = match staged.get(&key) {
                        Some(Some(document)) => Some(document.clone()),
                        Some(None) => None,
                        None => self.engine.get(&table, id)?,
                    };
                    let Some(mut merged) = existing.take() else {
                        return Err(EngineError::Validation(format!("记录不存在：{id}")));
                    };
                    if let Some(pairs) = changes.as_object() {
                        for (column, value) in pairs {
                            merged.insert(column.clone(), value.clone());
                        }
                    }
                    merged.insert("_id", Value::Str(id.clone()));
                    self.check_unique_staged(&table, &merged, Some(id), &staged)?;
                    let prepared = self.prepare_for_write(&table, merged, Some(id))?;
                    staged.insert(key, Some(prepared.clone()));
                    results.push(Value::Object(vec![
                        ("op".into(), Value::Str("update".into())),
                        ("table".into(), Value::Str(table)),
                        ("id".into(), Value::Str(id.clone())),
                        ("document".into(), prepared),
                    ]));
                }
                BatchOp::Delete { table, id } => {
                    let table = Self::validate_table(table)?;
                    self.require_schema(&table)?;
                    let key = (table.clone(), id.clone());
                    let existed = match staged.get(&key) {
                        Some(Some(_)) => true,
                        Some(None) => false,
                        None => self.engine.exists(&table, id)?,
                    };
                    staged.insert(key, None);
                    results.push(Value::Object(vec![
                        ("op".into(), Value::Str("delete".into())),
                        ("table".into(), Value::Str(table)),
                        ("id".into(), Value::Str(id.clone())),
                        ("deleted".into(), Value::Bool(existed)),
                    ]));
                }
            }
        }
        // 單一事務提交：WAL/segment 要麼全部生效，要麼全部不生效
        let mut transaction = self.engine.transaction()?;
        for ((table, id), document) in &staged {
            match document {
                Some(document) => transaction.put(table, id, document.clone())?,
                None => transaction.delete(table, id)?,
            }
        }
        transaction.commit()?;
        // 提交成功後同步記憶體索引與全文索引（失敗可由重啟重建補齊）
        for ((table, id), document) in &staged {
            match document {
                Some(document) => {
                    let _ = self.index_add(table, id, document);
                    let mut search_doc = document.clone();
                    let _ = self.resolve_record(table, &mut search_doc);
                    let search_columns = self.plans.read().text.get(table).cloned();
                    let _ = self
                        .search
                        .upsert(table, id, &search_doc, search_columns.as_deref());
                }
                None => {
                    let _ = self.index_remove(table, id);
                    let _ = self.search.delete(table, id);
                }
            }
        }
        Ok(results)
    }

    fn delete(&self, table: &str, record_id: &str) -> Result<bool, EngineError> {
        if record_id.is_empty() || !self.meta.read().contains_key(table) {
            return Ok(false);
        }
        let deleted = self.engine.delete(table, record_id)?;
        if deleted {
            self.index_remove(table, record_id)?;
            let _ = self.search.delete(table, record_id);
        }
        Ok(deleted)
    }

    fn delete_many(&self, table: &str, query: Option<&Value>) -> Result<usize, EngineError> {
        if !self.meta.read().contains_key(table) {
            return Ok(0);
        }
        let records = self.find(table, query, None, false, None, 0, false, None, None)?;
        if records.is_empty() {
            return Ok(0);
        }
        let ids: Vec<String> = records
            .iter()
            .filter_map(|record| record.get("_id").and_then(id_text))
            .collect();
        let mut transaction = self.engine.transaction()?;
        for doc_id in &ids {
            transaction.delete(table, doc_id)?;
        }
        transaction.commit()?;
        for doc_id in &ids {
            self.index_remove(table, doc_id)?;
            let _ = self.search.delete(table, doc_id);
        }
        Ok(ids.len())
    }

    fn rebuild_search(&self) -> Result<Value, EngineError> {
        self.search.clear()?;
        let tables: Vec<String> = self.meta.read().keys().cloned().collect();
        let mut indexed = 0usize;
        let mut table_count = 0usize;
        for table in tables {
            let search_columns = self.plans.read().text.get(&table).cloned();
            let documents = self.engine.scan_all(&table)?;
            for (doc_id, mut document) in documents {
                if document.is_object() {
                    let _ = self.resolve_record(&table, &mut document);
                    self.search
                        .upsert(&table, &doc_id, &document, search_columns.as_deref())?;
                    indexed += 1;
                }
            }
            table_count += 1;
        }
        self.search.commit_if_pending()?;
        Ok(Value::Object(vec![
            ("indexed".to_string(), Value::Int(indexed as i128)),
            ("tables".to_string(), Value::Int(table_count as i128)),
        ]))
    }

    fn ensure_search_index(&self) -> Result<(), EngineError> {
        let tables: Vec<String> = self.meta.read().keys().cloned().collect();
        let mut expected = 0u64;
        for table in &tables {
            expected += self.engine.count(table)? as u64;
        }
        if self.search.doc_count()? != expected {
            self.rebuild_search()?;
        }
        Ok(())
    }

    // ------------------------------------------------------------ 查询

    #[allow(clippy::too_many_arguments)]
    fn find(
        &self,
        table: &str,
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
        fields: Option<&[String]>,
        cursor: Option<&str>,
    ) -> Result<Vec<Value>, EngineError> {
        let Some(schema) = self.schema_or_none(table) else {
            return Ok(Vec::new());
        };
        let query = normalize_query(query)?;
        validate_find_args(&schema, &query, sort_by)?;
        let mut needed: Vec<String> = query.iter().map(|(column, _)| column.clone()).collect();
        if let Some(column) = sort_by {
            needed.push(column.to_string());
        }
        self.ensure_indexes(table, &needed)?;
        let cursor_key = match (sort_by, cursor) {
            (Some(_), Some(raw)) if !raw.trim().is_empty() => Some(parse_cursor(raw)?),
            _ => None,
        };
        let ids = {
            let mut state = self.indexes.lock();
            let candidate = candidate_ids(&mut state, table, &query)?;
            page_ids(
                &mut state,
                table,
                &candidate,
                sort_by,
                reverse,
                offset,
                limit,
                cursor_key,
            )?
        };
        self.fetch(table, &ids, resolve_blobs, fields)
    }

    fn fetch(
        &self,
        table: &str,
        ids: &[String],
        resolve_blobs: bool,
        fields: Option<&[String]>,
    ) -> Result<Vec<Value>, EngineError> {
        let mut records = Vec::with_capacity(ids.len());
        for doc_id in ids {
            if let Some(mut document) = self.get(table, doc_id, resolve_blobs)? {
                if let Some(fields) = fields {
                    // 在逐条读取时立即裁剪字段，避免整表 5 万条完整文档同时驻留内存
                    document = match document {
                        Value::Object(pairs) => Value::Object(
                            pairs
                                .into_iter()
                                .filter(|(key, _)| {
                                    key == "_id" || fields.iter().any(|name| name == key)
                                })
                                .collect(),
                        ),
                        other => other,
                    };
                }
                records.push(document);
            }
        }
        Ok(records)
    }

    fn count(&self, table: &str, query: Option<&Value>) -> Result<usize, EngineError> {
        if self.schema_or_none(table).is_none() {
            return Ok(0);
        }
        let query = normalize_query(query)?;
        if query.is_empty() {
            return self.engine.count(table);
        }
        let schema = self.require_schema(table)?;
        validate_find_args(&schema, &query, None)?;
        let columns: Vec<String> = query.iter().map(|(column, _)| column.clone()).collect();
        self.ensure_indexes(table, &columns)?;
        let mut state = self.indexes.lock();
        Ok(candidate_ids(&mut state, table, &query)?.len())
    }

    fn aggregate(
        &self,
        table: &str,
        column: &str,
        op: &str,
        query: Option<&Value>,
    ) -> Result<Value, EngineError> {
        let op = op.to_lowercase();
        if !matches!(op.as_str(), "count" | "sum" | "avg" | "min" | "max") {
            return Err(EngineError::Validation(format!(
                "不支持的聚合操作：{op}"
            )));
        }
        let schema = self.require_schema(table)?;
        if !schema.columns.iter().any(|item| item == column) {
            return Err(EngineError::Validation(format!("列不存在：{column}")));
        }
        let query = normalize_query(query)?;
        validate_find_args(&schema, &query, None)?;
        let mut needed: Vec<String> = query.iter().map(|(item, _)| item.clone()).collect();
        needed.push(column.to_string());
        self.ensure_indexes(table, &needed)?;
        let mut state = self.indexes.lock();
        let candidate = candidate_ids(&mut state, table, &query)?;
        let index = state
            .columns
            .get(table)
            .and_then(|columns| columns.get(column))
            .ok_or_else(|| EngineError::Internal(format!("缺少聚合列索引：{column}")))?;
        let values: Vec<Value> = candidate
            .iter()
            .filter_map(|doc_id| index.values.get(doc_id))
            .filter(|value| !value.is_null())
            .cloned()
            .collect();
        Ok(aggregate_values(&values, &op))
    }

    fn group_aggregate(
        &self,
        table: &str,
        group_column: &str,
        value_column: &str,
        op: &str,
        query: Option<&Value>,
    ) -> Result<Value, EngineError> {
        let op = op.to_lowercase();
        if !matches!(op.as_str(), "count" | "sum" | "avg" | "min" | "max") {
            return Err(EngineError::Validation(format!(
                "不支持的聚合操作：{op}"
            )));
        }
        let schema = self.require_schema(table)?;
        if !schema.columns.iter().any(|item| item == group_column)
            || !schema.columns.iter().any(|item| item == value_column)
        {
            return Err(EngineError::Validation("分组列或聚合列不存在".into()));
        }
        let query = normalize_query(query)?;
        validate_find_args(&schema, &query, None)?;
        let mut needed: Vec<String> = query.iter().map(|(item, _)| item.clone()).collect();
        needed.push(group_column.to_string());
        needed.push(value_column.to_string());
        self.ensure_indexes(table, &needed)?;
        let mut state = self.indexes.lock();
        let candidate = candidate_ids(&mut state, table, &query)?;
        let columns = state
            .columns
            .get(table)
            .ok_or_else(|| EngineError::Internal("缺少分组索引".into()))?;
        let group_index = columns
            .get(group_column)
            .ok_or_else(|| EngineError::Internal("缺少分组列索引".into()))?;
        let value_index = columns
            .get(value_column)
            .ok_or_else(|| EngineError::Internal("缺少聚合列索引".into()))?;
        let mut groups: Vec<(Value, Vec<Value>)> = Vec::new();
        let mut positions: HashMap<String, usize> = HashMap::new();
        for doc_id in &candidate {
            let group = group_index
                .values
                .get(doc_id)
                .cloned()
                .unwrap_or(Value::Null);
            let value = value_index
                .values
                .get(doc_id)
                .cloned()
                .unwrap_or(Value::Null);
            let key = unique_key(&group);
            let position = match positions.get(&key) {
                Some(position) => *position,
                None => {
                    groups.push((group, Vec::new()));
                    positions.insert(key, groups.len() - 1);
                    groups.len() - 1
                }
            };
            groups[position].1.push(value);
        }
        let mut result = Vec::with_capacity(groups.len());
        for (group, values) in groups {
            let clean: Vec<Value> = values
                .into_iter()
                .filter(|value| !value.is_null())
                .collect();
            result.push((group_key_text(&group), aggregate_values(&clean, &op)));
        }
        Ok(Value::Object(result))
    }

    #[allow(clippy::too_many_arguments)]
    fn search_text(
        &self,
        table: &str,
        keyword: &str,
        columns: &[String],
        query: Option<&Value>,
        sort_by: Option<&str>,
        reverse: bool,
        limit: Option<usize>,
        offset: usize,
        resolve_blobs: bool,
        fields: Option<&[String]>,
        cursor: Option<&str>,
    ) -> Result<(usize, Vec<Value>), EngineError> {
        let Some(schema) = self.schema_or_none(table) else {
            return Ok((0, Vec::new()));
        };
        let keyword = keyword.trim().to_lowercase();
        if keyword.is_empty() {
            let total = self.count(table, query)?;
            let records = self.find(
                table,
                query,
                sort_by,
                reverse,
                limit,
                offset,
                resolve_blobs,
                fields,
                cursor,
            )?;
            return Ok((total, records));
        }
        let query = normalize_query(query)?;
        validate_find_args(&schema, &query, sort_by)?;
        let mut needed: Vec<String> = query.iter().map(|(column, _)| column.clone()).collect();
        if let Some(column) = sort_by {
            needed.push(column.to_string());
        }
        self.ensure_indexes(table, &needed)?;
        // 優先使用 Tantivy 全文索引（BM25 相關度、中文/符號 bigram）；失敗或查詢過短時退回舊文字索引
        if let Some(hits) = self.search.search(table, &keyword, 20000)? {
            let mut ranked: Vec<(String, f32)> = hits.into_iter().collect();
            ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            let (total, ids) = {
                let mut state = self.indexes.lock();
                match state.all_ids.get(table) {
                    Some(ids) => ranked.retain(|(doc_id, _)| ids.set.contains(doc_id)),
                    None => ranked.clear(),
                }
                if !query.is_empty() {
                    let filtered = candidate_ids(&mut state, table, &query)?;
                    ranked.retain(|(doc_id, _)| filtered.contains(doc_id));
                }
                let total = ranked.len();
                let ids = if let Some(sort_col) = sort_by {
                    let candidate: HashSet<String> =
                        ranked.into_iter().map(|(doc_id, _)| doc_id).collect();
                    let cursor_key = match cursor {
                        Some(raw) if !raw.trim().is_empty() => Some(parse_cursor(raw)?),
                        _ => None,
                    };
                    page_ids(
                        &mut state,
                        table,
                        &candidate,
                        Some(sort_col),
                        reverse,
                        offset,
                        limit,
                        cursor_key,
                    )?
                } else {
                    let start = offset.min(total);
                    let end = match limit {
                        Some(lim) if lim > 0 => (start + lim).min(total),
                        Some(_) => start,
                        None => total,
                    };
                    ranked[start..end]
                        .iter()
                        .map(|(doc_id, _)| doc_id.clone())
                        .collect()
                };
                (total, ids)
            };
            let records = self.fetch(table, &ids, resolve_blobs, fields)?;
            return Ok((total, records));
        }
        let text_index = self.ensure_text_index(table, columns)?;
        // 文本扫描可能遍历 5 万条文档，必须在索引锁之外执行，否则会串行化所有并发检索
        let mut candidate: HashSet<String> = text_index
            .values
            .iter()
            .filter(|(_, text)| text.contains(&keyword))
            .map(|(doc_id, _)| doc_id.clone())
            .collect();
        let (total, ids) = {
            let mut state = self.indexes.lock();
            match state.all_ids.get(table) {
                Some(ids) => candidate.retain(|doc_id| ids.set.contains(doc_id)),
                None => candidate.clear(),
            }
            if !query.is_empty() {
                let filtered = candidate_ids(&mut state, table, &query)?;
                candidate.retain(|doc_id| filtered.contains(doc_id));
            }
            let total = candidate.len();
            let cursor_key = match (sort_by, cursor) {
                (Some(_), Some(raw)) if !raw.trim().is_empty() => Some(parse_cursor(raw)?),
                _ => None,
            };
            let page = page_ids(
                &mut state,
                table,
                &candidate,
                sort_by,
                reverse,
                offset,
                limit,
                cursor_key,
            )?;
            (total, page)
        };
        let records = self.fetch(table, &ids, resolve_blobs, fields)?;
        Ok((total, records))
    }

    // ------------------------------------------------------------ 索引维护

    fn index_file(&self, table: &str) -> PathBuf {
        self.root.join(INDEX_ROOT).join(format!("{table}.idx.gz"))
    }

    fn ensure_indexes(&self, table: &str, columns: &[String]) -> Result<(), EngineError> {
        let plans = self.plans.read().clone();
        let mut wanted: HashSet<String> = columns
            .iter()
            .filter(|column| !column.is_empty())
            .cloned()
            .collect();
        if let Some(plan) = plans.index.get(table) {
            wanted.extend(plan.iter().cloned());
        }
        wanted.remove("_id");
        let text_columns = plans
            .text
            .get(table)
            .cloned()
            .filter(|columns| !columns.is_empty());
        let order_columns: HashSet<String> = plans
            .order
            .get(table)
            .map(|columns| columns.iter().cloned().collect())
            .unwrap_or_default();
        {
            let mut state = self.indexes.lock();
            if !state.all_ids.contains_key(table) {
                let ids = self.engine.doc_ids(table)?;
                state.all_ids.insert(table.to_string(), AllIds::from_ids(ids));
            }
            let build_text = text_columns.is_some() && !state.texts.contains_key(table);
            let missing: Vec<String> = {
                let table_indexes = state.columns.entry(table.to_string()).or_default();
                let mut missing: Vec<String> = wanted
                    .iter()
                    .filter(|column| !table_indexes.contains_key(column.as_str()))
                    .cloned()
                    .collect();
                // 索引能力隨計畫升級（例如新增排序 / 範圍查詢）時，重建舊結構的索引
                for column in &wanted {
                    if let Some(index) = table_indexes.get(column.as_str()) {
                        if !index.need_eq || index.need_order != order_columns.contains(column.as_str()) {
                            missing.push(column.clone());
                        }
                    }
                }
                missing.sort();
                missing.dedup();
                for column in &missing {
                    table_indexes.remove(column.as_str());
                }
                missing
            };
            if missing.is_empty() && !build_text {
                return Ok(());
            }
            let mut text_index: Option<TextIndex> = None;
            {
                let table_indexes = state.columns.entry(table.to_string()).or_default();
                for column in &missing {
                    table_indexes.insert(
                        column.clone(),
                        ColumnIndex::new(column, true, order_columns.contains(column)),
                    );
                }
                if build_text {
                    text_index = text_columns.clone().map(TextIndex::new);
                }
                for (doc_id, document) in self.engine.scan_all(table)? {
                    for column in &missing {
                        if let Some(index) = table_indexes.get_mut(column) {
                            index.append(&doc_id, &document);
                        }
                    }
                    if let Some(index) = text_index.as_mut() {
                        index.add(&doc_id, &document);
                    }
                }
                for column in &missing {
                    if let Some(index) = table_indexes.get_mut(column) {
                        index.finalize();
                    }
                }
            }
            if let Some(index) = text_index {
                state.texts.insert(table.to_string(), Arc::new(index));
            }
            state.dirty.insert(table.to_string());
        }
        self.save_indexes(Some(table))?;
        Ok(())
    }

    fn ensure_text_index(
        &self,
        table: &str,
        columns: &[String],
    ) -> Result<Arc<TextIndex>, EngineError> {
        let columns = clean_columns(columns);
        {
            let state = self.indexes.lock();
            if let Some(index) = state.texts.get(table) {
                if index.columns == columns {
                    // 文本索引可能包含 5 万条文档，命中时共享 Arc，避免每次检索复制整张索引
                    return Ok(Arc::clone(index));
                }
            }
        }
        let mut index = TextIndex::new(columns);
        let index = {
            // 与 Python 一致：持锁扫描，避免写入线程与重建交错
            let mut state = self.indexes.lock();
            for (doc_id, document) in self.engine.scan_all(table)? {
                index.add(&doc_id, &document);
            }
            let index = Arc::new(index);
            state.texts.insert(table.to_string(), Arc::clone(&index));
            state.dirty.insert(table.to_string());
            index
        };
        self.save_indexes(Some(table))?;
        Ok(index)
    }

    fn index_add(&self, table: &str, doc_id: &str, document: &Value) -> Result<(), EngineError> {
        {
            let mut state = self.indexes.lock();
            if let Some(ids) = state.all_ids.get_mut(table) {
                ids.insert(doc_id);
            }
            if let Some(columns) = state.columns.get_mut(table) {
                for index in columns.values_mut() {
                    index.add(doc_id, document);
                }
            }
            if let Some(text) = state.texts.get_mut(table) {
                Arc::make_mut(text).add(doc_id, document);
            }
            state.dirty.insert(table.to_string());
        }
        Ok(())
    }

    fn index_remove(&self, table: &str, doc_id: &str) -> Result<(), EngineError> {
        {
            let mut state = self.indexes.lock();
            if let Some(ids) = state.all_ids.get_mut(table) {
                ids.remove(doc_id);
            }
            if let Some(columns) = state.columns.get_mut(table) {
                for index in columns.values_mut() {
                    index.remove(doc_id);
                }
            }
            if let Some(text) = state.texts.get_mut(table) {
                Arc::make_mut(text).remove(doc_id);
            }
            state.dirty.insert(table.to_string());
        }
        Ok(())
    }

    fn index_update(&self, table: &str, doc_id: &str, document: &Value) -> Result<(), EngineError> {
        {
            let mut state = self.indexes.lock();
            if let Some(columns) = state.columns.get_mut(table) {
                for index in columns.values_mut() {
                    index.add(doc_id, document);
                }
            }
            if let Some(text) = state.texts.get_mut(table) {
                Arc::make_mut(text).add(doc_id, document);
            }
            state.dirty.insert(table.to_string());
        }
        Ok(())
    }

    fn drop_indexes(&self, table: &str) {
        let mut state = self.indexes.lock();
        state.columns.remove(table);
        state.texts.remove(table);
        state.all_ids.remove(table);
        state.versions.remove(table);
        state.dirty.remove(table);
    }

    fn save_indexes(&self, only: Option<&str>) -> Result<(), EngineError> {
        let tables: Vec<String> = match only {
            Some(table) => vec![table.to_string()],
            None => self.indexes.lock().indexed_tables(),
        };
        for table in tables {
            let snapshot = {
                let state = self.indexes.lock();
                self.build_snapshot(&state, &table)?
            };
            let Some((payload, version)) = snapshot else {
                continue;
            };
            atomic_write_bytes(&self.index_file(&table), &payload)?;
            {
                let mut state = self.indexes.lock();
                state.versions.insert(table.clone(), version.clone());
                state.dirty.remove(&table);
            }
        }
        Ok(())
    }

    fn build_snapshot(
        &self,
        state: &IndexState,
        table: &str,
    ) -> Result<Option<(Vec<u8>, String)>, EngineError> {
        let columns = state.columns.get(table);
        let text = state.texts.get(table);
        if columns.is_none() && text.is_none() {
            return Ok(None);
        }
        let version = self.engine.collection_digest(table)?;
        let mut indexes: Vec<SnapshotIndex> = columns
            .map(|columns| {
                columns
                    .values()
                    .map(|index| {
                        let mut values: Vec<(String, Value)> = index
                            .values
                            .iter()
                            .map(|(doc_id, value)| (doc_id.clone(), value.clone()))
                            .collect();
                        values.sort_by(|left, right| left.0.cmp(&right.0));
                        SnapshotIndex {
                            column: index.column.clone(),
                            need_eq: index.need_eq,
                            need_order: index.need_order,
                            values,
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        indexes.sort_by(|left, right| left.column.cmp(&right.column));
        let text = text.map(|index| {
            let mut values: Vec<(String, String)> = index
                .values
                .iter()
                .map(|(doc_id, value)| (doc_id.clone(), value.clone()))
                .collect();
            values.sort_by(|left, right| left.0.cmp(&right.0));
            SnapshotText {
                columns: index.columns.clone(),
                values,
            }
        });
        let all_ids = state
            .all_ids
            .get(table)
            .map(|ids| ids.order.clone())
            .unwrap_or_default();
        let snapshot = Snapshot {
            format: INDEX_FORMAT,
            engine: "rust".to_string(),
            table: table.to_string(),
            version: version.clone(),
            indexes,
            text,
            all_ids,
        };
        let raw = serde_json::to_vec(&snapshot)
            .map_err(|error| EngineError::Internal(format!("索引快照序列化失败：{error}")))?;
        Ok(Some((gzip_compress(&raw), version)))
    }

    fn load_index_snapshots(&self) -> Result<(), EngineError> {
        let directory = self.root.join(INDEX_ROOT);
        if !directory.is_dir() {
            return Ok(());
        }
        if let Ok(entries) = fs::read_dir(&directory) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|value| value.to_str()) == Some("tmp") {
                    let _ = fs::remove_file(&path);
                }
            }
        }
        let mut files: Vec<PathBuf> = Vec::new();
        if let Ok(entries) = fs::read_dir(&directory) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .map(|name| name.ends_with(".idx.gz"))
                    .unwrap_or(false)
                {
                    files.push(path);
                }
            }
        }
        files.sort();
        let tables: HashSet<String> = self.meta.read().keys().cloned().collect();
        for path in files {
            let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
                continue;
            };
            let Some(table) = name.strip_suffix(".idx.gz") else {
                continue;
            };
            if !tables.contains(table) {
                continue;
            }
            let Ok(raw) = fs::read(&path) else {
                continue;
            };
            let Ok(data) = gzip_decompress(&raw) else {
                continue;
            };
            let Ok(snapshot) = serde_json::from_slice::<Snapshot>(&data) else {
                continue;
            };
            if snapshot.format != INDEX_FORMAT || snapshot.engine != "rust" {
                continue;
            }
            self.restore_index_snapshot(table, snapshot);
        }
        Ok(())
    }

    fn restore_index_snapshot(&self, table: &str, snapshot: Snapshot) {
        let mut columns: HashMap<String, ColumnIndex> = HashMap::new();
        for data in snapshot.indexes {
            let mut index = ColumnIndex::new(&data.column, data.need_eq, data.need_order);
            for (doc_id, value) in data.values {
                if let Some(eq) = index.eq.as_mut() {
                    eq.entry(unique_key(&value))
                        .or_default()
                        .insert(doc_id.clone());
                }
                if let Some(ordered) = index.ordered.as_mut() {
                    ordered
                        .entry(sort_key(Some(&value)))
                        .or_default()
                        .insert(doc_id.clone());
                }
                index.values.insert(doc_id, value);
            }
            index.finalize();
            columns.insert(data.column.clone(), index);
        }
        let mut state = self.indexes.lock();
        state.columns.insert(table.to_string(), columns);
        if let Some(text) = snapshot.text {
            let mut index = TextIndex::new(text.columns);
            for (doc_id, value) in text.values {
                index.values.insert(doc_id, value);
            }
            state.texts.insert(table.to_string(), Arc::new(index));
        }
        state
            .all_ids
            .insert(table.to_string(), AllIds::from_ids(snapshot.all_ids));
        state
            .versions
            .insert(table.to_string(), snapshot.version);
    }

    // ------------------------------------------------------------ 预热

    fn start_warmup(self: &Arc<Self>, background: bool) {
        let plans = self.plans.read().clone();
        let tables: Vec<String> = self.meta.read().keys().cloned().collect();
        for table in tables {
            let mut plan: HashSet<String> = plans
                .index
                .get(&table)
                .map(|columns| columns.iter().cloned().collect())
                .unwrap_or_default();
            if let Some(order_columns) = plans.order.get(&table) {
                plan.extend(order_columns.iter().cloned());
            }
            let text_plan: Vec<String> = plans
                .text
                .get(&table)
                .cloned()
                .unwrap_or_default();
            if plan.is_empty() && text_plan.is_empty() {
                continue;
            }
            let Ok(current) = self.engine.collection_digest(&table) else {
                continue;
            };
            let (loaded, loaded_columns, text_ok) = {
                let state = self.indexes.lock();
                let loaded = state
                    .versions
                    .get(&table)
                    .cloned()
                    .unwrap_or_default();
                let loaded_columns: HashSet<String> = state
                    .columns
                    .get(&table)
                    .map(|columns| columns.keys().cloned().collect())
                    .unwrap_or_default();
                let text_ok = text_plan.is_empty()
                    || state
                        .texts
                        .get(&table)
                        .map(|index| index.columns == text_plan)
                        .unwrap_or(false);
                (loaded, loaded_columns, text_ok)
            };
            let plan_ok = plan.iter().all(|column| loaded_columns.contains(column));
            if loaded == current && plan_ok && text_ok {
                continue;
            }
            if background {
                let weak = Arc::downgrade(self);
                let name = format!("jsonlite-rs-warm-{table}");
                let table_for_thread = table.clone();
                let handle = std::thread::Builder::new().name(name).spawn(move || {
                    if let Some(inner) = weak.upgrade() {
                        let store = JsonEngineStore { inner };
                        let _ = store.inner.warm_table(&table_for_thread);
                    }
                });
                if let Ok(handle) = handle {
                    self.warm_threads.lock().push(handle);
                }
            } else {
                let _ = self.warm_table(&table);
            }
        }
    }

    fn warm_table(&self, table: &str) -> Result<(), EngineError> {
        {
            let mut warming = self.warming.lock();
            if !warming.insert(table.to_string()) {
                return Ok(());
            }
        }
        let result = (|| -> Result<(), EngineError> {
            let plans = self.plans.read().clone();
            let mut plan: HashSet<String> = plans
                .index
                .get(table)
                .map(|columns| columns.iter().cloned().collect())
                .unwrap_or_default();
            let order_columns: HashSet<String> = plans
                .order
                .get(table)
                .map(|columns| columns.iter().cloned().collect())
                .unwrap_or_default();
            plan.extend(order_columns.iter().cloned());
            let text_columns = plans
                .text
                .get(table)
                .cloned()
                .filter(|columns| !columns.is_empty());
            for _attempt in 0..3 {
                let started = self.engine.collection_digest(table)?;
                let mut indexes: HashMap<String, ColumnIndex> = HashMap::new();
                for column in &plan {
                    indexes.insert(
                        column.clone(),
                        ColumnIndex::new(column, true, order_columns.contains(column)),
                    );
                }
                let mut text_index = text_columns.clone().map(TextIndex::new);
                let all_ids = AllIds::from_ids(self.engine.doc_ids(table)?);
                for (doc_id, document) in self.engine.scan_all(table)? {
                    for index in indexes.values_mut() {
                        index.append(&doc_id, &document);
                    }
                    if let Some(index) = text_index.as_mut() {
                        index.add(&doc_id, &document);
                    }
                }
                for index in indexes.values_mut() {
                    index.finalize();
                }
                let finished = self.engine.collection_digest(table)?;
                if started != finished {
                    continue;
                }
                {
                    let mut state = self.indexes.lock();
                    state.columns.insert(table.to_string(), indexes);
                    state.all_ids.insert(table.to_string(), all_ids);
                    if let Some(index) = text_index {
                        state.texts.insert(table.to_string(), Arc::new(index));
                    }
                    state.versions.insert(table.to_string(), finished.clone());
                    state.dirty.remove(table);
                }
                self.save_indexes(Some(table))?;
                return Ok(());
            }
            Ok(())
        })();
        self.warming.lock().remove(table);
        result
    }

    fn wait_warmup(&self, timeout: Option<Duration>) {
        let deadline = timeout.map(|value| Instant::now() + value);
        let handles: Vec<std::thread::JoinHandle<()>> =
            self.warm_threads.lock().drain(..).collect();
        if handles.is_empty() {
            return;
        }
        let mut pending: Vec<std::thread::JoinHandle<()>> = Vec::new();
        for handle in handles {
            let mut done = false;
            loop {
                if handle.is_finished() {
                    done = true;
                    break;
                }
                if deadline.map(|value| Instant::now() >= value).unwrap_or(false) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            if done {
                let _ = handle.join();
            } else {
                pending.push(handle);
            }
        }
        self.warm_threads.lock().extend(pending);
    }

    // ------------------------------------------------------------ blob

    fn blob_dir(&self, table: &str) -> PathBuf {
        self.root.join(BLOB_ROOT).join(table)
    }

    fn blob_path(&self, table: &str, name: &str) -> Result<PathBuf, EngineError> {
        let candidate = Path::new(name);
        let valid_name = candidate.file_name().and_then(|value| value.to_str()) == Some(name);
        let valid_suffix = candidate.extension().and_then(|value| value.to_str()) == Some("blob");
        if !valid_name || !valid_suffix {
            return Err(EngineError::Validation(format!(
                "非法 blob 文件名：{name}"
            )));
        }
        Ok(self.blob_dir(table).join(name))
    }

    fn write_blob(&self, table: &str, value: &str) -> Result<String, EngineError> {
        let directory = self.blob_dir(table);
        fs::create_dir_all(&directory)?;
        let name = format!("{}.blob", Uuid::new_v4().simple());
        atomic_write_bytes(&directory.join(&name), value.as_bytes())?;
        Ok(name)
    }

    fn externalize(
        &self,
        table: &str,
        document: &mut Value,
        schema: &Schema,
    ) -> Result<usize, EngineError> {
        if self.options.blob_threshold <= 0 {
            return Ok(0);
        }
        let mut protected: HashSet<&str> = HashSet::new();
        for column in &schema.unique_columns {
            protected.insert(column.as_str());
        }
        for column in &schema.hash {
            protected.insert(column.as_str());
        }
        for column in &schema.order {
            protected.insert(column.as_str());
        }
        let mut count = 0;
        let Some(pairs) = document.as_object_mut() else {
            return Ok(0);
        };
        for (column, value) in pairs.iter_mut() {
            if column == "_id" || protected.contains(column.as_str()) {
                continue;
            }
            if let Value::Str(text) = value {
                if text.chars().count() as i64 > self.options.blob_threshold {
                    let name = self.write_blob(table, text)?;
                    *value = Value::Object(vec![("$blob".into(), Value::Str(name))]);
                    count += 1;
                }
            }
        }
        Ok(count)
    }

    fn resolve_record(&self, table: &str, document: &mut Value) -> Result<(), EngineError> {
        let names: Vec<(String, String)> = document
            .as_object()
            .map(|pairs| {
                pairs
                    .iter()
                    .filter_map(|(column, value)| {
                        blob_name(value).map(|name| (column.clone(), name.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        for (column, name) in names {
            let path = self.blob_path(table, &name)?;
            let text = fs::read_to_string(&path).map_err(|_| {
                EngineError::Validation(format!("blob 文件缺失：{}", path.display()))
            })?;
            document.insert(column, Value::Str(text));
        }
        Ok(())
    }

    fn read_blob(
        &self,
        table: &str,
        record_id: &str,
        column: &str,
    ) -> Result<Option<Value>, EngineError> {
        let Some(document) = self.get(table, record_id, false)? else {
            return Ok(None);
        };
        let Some(value) = document.get(column).cloned() else {
            return Ok(None);
        };
        if let Some(name) = blob_name(&value) {
            let path = self.blob_path(table, name)?;
            let text = fs::read_to_string(&path).map_err(|_| {
                EngineError::Validation(format!("blob 文件缺失：{}", path.display()))
            })?;
            return Ok(Some(Value::Str(text)));
        }
        Ok(Some(value))
    }

    fn blob_columns(&self, table: &str) -> Result<Value, EngineError> {
        let mut columns: HashSet<String> = HashSet::new();
        for (_, document) in self.engine.scan_all(table)? {
            if let Some(pairs) = document.as_object() {
                for (column, value) in pairs {
                    if blob_name(value).is_some() {
                        columns.insert(column.clone());
                    }
                }
            }
        }
        let mut columns: Vec<String> = columns.into_iter().collect();
        columns.sort();
        Ok(Value::Array(columns.into_iter().map(Value::Str).collect()))
    }

    fn blob_stats(&self, table: &str) -> Result<Value, EngineError> {
        let directory = self.blob_dir(table);
        let mut count = 0i128;
        let mut bytes = 0i128;
        if directory.is_dir() {
            if let Ok(entries) = fs::read_dir(&directory) {
                for entry in entries.flatten() {
                    if let Ok(metadata) = entry.metadata() {
                        if metadata.is_file() {
                            count += 1;
                            bytes += metadata.len() as i128;
                        }
                    }
                }
            }
        }
        Ok(Value::Object(vec![
            ("count".into(), Value::Int(count)),
            ("bytes".into(), Value::Int(bytes)),
            (
                "path".into(),
                Value::Str(directory.to_string_lossy().to_string()),
            ),
        ]))
    }

    fn gc_blobs(&self, table: Option<&str>) -> Result<usize, EngineError> {
        // 与在线备份互斥：防止删除备份快照仍引用的 blob 文件。
        let _maintenance = self.maintenance.lock();
        let tables: Vec<String> = match table {
            Some(table) => vec![table.to_string()],
            None => self.meta.read().keys().cloned().collect(),
        };
        let mut removed = 0usize;
        for table in tables {
            let directory = self.blob_dir(&table);
            if !directory.is_dir() {
                continue;
            }
            let mut referenced: HashSet<String> = HashSet::new();
            for (_, document) in self.engine.scan_all(&table)? {
                if let Some(pairs) = document.as_object() {
                    for (_, value) in pairs {
                        if let Some(name) = blob_name(value) {
                            referenced.insert(name.to_string());
                        }
                    }
                }
            }
            if let Ok(entries) = fs::read_dir(&directory) {
                for entry in entries.flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if entry.path().is_file() && !referenced.contains(&name) {
                        if fs::remove_file(entry.path()).is_ok() {
                            removed += 1;
                        }
                    }
                }
            }
        }
        Ok(removed)
    }

    fn migrate_blobs(&self, table: Option<&str>) -> Result<usize, EngineError> {
        // 与在线备份互斥：迁移会重写文档并生成新 blob。
        let _maintenance = self.maintenance.lock();
        let tables: Vec<String> = match table {
            Some(table) => vec![table.to_string()],
            None => self.meta.read().keys().cloned().collect(),
        };
        let mut total = 0usize;
        for table in tables {
            let Some(schema) = self.schema_or_none(&table) else {
                continue;
            };
            let mut changed = 0usize;
            for (doc_id, document) in self.engine.scan_all(&table)? {
                let mut document = document;
                let before = document.clone();
                changed += self.externalize(&table, &mut document, &schema)?;
                if document != before {
                    self.engine.put(&table, &doc_id, document)?;
                }
            }
            if changed > 0 {
                self.drop_indexes(&table);
                total += changed;
            }
        }
        Ok(total)
    }

    // ------------------------------------------------------------ 维护

    fn reload(&self) -> Result<(), EngineError> {
        self.wait_warmup(Some(Duration::from_secs(30)));
        self.save_indexes(None)?;
        *self.indexes.lock() = IndexState::default();
        // 不重新打开引擎：进程锁保证没有外部写入，重读元数据与索引快照即可
        let meta = load_meta(&self.engine)?;
        *self.meta.write() = meta;
        self.load_index_snapshots()
    }

    fn close(&self) -> Result<(), EngineError> {
        self.wait_warmup(Some(Duration::from_secs(30)));
        let saved = self.save_indexes(None);
        self.search.close();
        self.signal.stop.store(true, AtomicOrdering::Release);
        if let Some(handle) = self.saver_thread.lock().take() {
            let _ = handle.join();
        }
        self.engine.close()?;
        saved
    }

}
