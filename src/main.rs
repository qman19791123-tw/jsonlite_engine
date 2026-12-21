//! `jsonlite` 命令行：通用 JSON 文檔庫的本地存儲、維護與 HTTP 服務。
//!
//! 用法：`jsonlite [--root <目录>] <命令> [参数...]`
//!
//! 数据命令走 [`JsonEngineStore`]（表结构 / 索引 / blob），维护命令
//! （`fsck`、`repair`、`backup`、`restore`）直接操作文件，不需要打开引擎。

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;

use jsonlite_engine_rs::backup::{self, BackupConfig, BackupManager};
use jsonlite_engine_rs::expression;
use jsonlite_engine_rs::maintenance;
use jsonlite_engine_rs::store::StoreOptions;
use jsonlite_engine_rs::{EngineError, JsonEngineStore, Value};

const VALUE_OPTIONS: &[&str] = &[
    "root",
    "query",
    "sort-by",
    "limit",
    "offset",
    "agg",
    "columns",
    "unique",
    "file",
    "to",
    "blob-threshold",
    "http",
    "backup-dir",
    "backup-interval",
    "backup-keep",
    "config",
    "cache-bytes",
    "memtable-bytes",
    "wal-bytes",
    "compact-segments",
    "index-save-interval-secs",
    "write-queue-capacity",
    "write-queue-bytes",
    "write-batch-max",
    "write-batch-window-ms",
    "write-queue-timeout-ms",
    "databases-dir",
];

const FLAG_OPTIONS: &[&str] = &["resolve-blobs", "reverse", "help"];

struct Args {
    command: String,
    positional: Vec<String>,
    options: HashMap<String, String>,
    flags: HashSet<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct FileConfig {
    #[serde(default)]
    storage: StorageFileConfig,
    #[serde(default)]
    backup: BackupFileConfig,
    #[serde(default)]
    write_queue: WriteQueueFileConfig,
    #[serde(default)]
    server: ServerFileConfig,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct StorageFileConfig {
    cache_bytes: Option<usize>,
    memtable_bytes: Option<usize>,
    wal_bytes: Option<usize>,
    blob_threshold: Option<i64>,
    sync_writes: Option<bool>,
    compact_segments: Option<usize>,
    index_save_interval_secs: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct BackupFileConfig {
    dir: Option<String>,
    interval_secs: Option<u64>,
    keep: Option<usize>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct WriteQueueFileConfig {
    max_commands: Option<usize>,
    max_bytes: Option<usize>,
    batch_max: Option<usize>,
    batch_window_ms: Option<u64>,
    submit_timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct ServerFileConfig {
    http: Option<String>,
    databases_dir: Option<String>,
}

impl Args {
    fn parse(raw: Vec<String>) -> Result<Args, EngineError> {
        let mut positional: Vec<String> = Vec::new();
        let mut options: HashMap<String, String> = HashMap::new();
        let mut flags: HashSet<String> = HashSet::new();
        let mut index = 0usize;
        while index < raw.len() {
            let token = &raw[index];
            if let Some(rest) = token.strip_prefix("--") {
                if let Some((key, value)) = rest.split_once('=') {
                    options.insert(key.to_string(), value.to_string());
                    index += 1;
                    continue;
                }
                if VALUE_OPTIONS.contains(&rest) {
                    let value = raw.get(index + 1).cloned().ok_or_else(|| {
                        EngineError::Validation(format!("--{rest} 缺少取值"))
                    })?;
                    options.insert(rest.to_string(), value);
                    index += 2;
                    continue;
                }
                if FLAG_OPTIONS.contains(&rest) {
                    flags.insert(rest.to_string());
                    index += 1;
                    continue;
                }
                return Err(EngineError::Validation(format!("未知选项：--{rest}")));
            }
            positional.push(token.clone());
            index += 1;
        }
        if positional.is_empty() {
            return Err(EngineError::Validation("缺少命令".into()));
        }
        let command = positional.remove(0);
        Ok(Args {
            command,
            positional,
            options,
            flags,
        })
    }

    fn option(&self, key: &str) -> Option<&str> {
        self.options.get(key).map(String::as_str)
    }

    fn flag(&self, key: &str) -> bool {
        self.flags.contains(key)
    }

    fn root(&self) -> PathBuf {
        PathBuf::from(self.option("root").unwrap_or("."))
    }

    fn positional(&self, index: usize, name: &str) -> Result<&str, EngineError> {
        self.positional
            .get(index)
            .map(String::as_str)
            .ok_or_else(|| EngineError::Validation(format!("缺少参数：{name}")))
    }
}

fn print_value(value: &Value) {
    println!(
        "{}",
        serde_json::to_string_pretty(&value.to_json()).unwrap_or_else(|_| "null".to_string())
    );
}

fn parse_query(text: Option<&str>) -> Result<Option<Value>, EngineError> {
    match text {
        None | Some("") => Ok(None),
        Some(raw) => {
            let parsed: serde_json::Value = serde_json::from_str(raw)
                .map_err(|error| EngineError::Validation(format!("查询条件不是合法 JSON：{error}")))?;
            Ok(Some(Value::from_json(&parsed)))
        }
    }
}

fn clean_list(text: &str) -> Vec<String> {
    text.split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .collect()
}

fn read_document(path: Option<&str>) -> Result<Value, EngineError> {
    let mut raw = String::new();
    match path {
        None | Some("-") => {
            std::io::stdin()
                .read_to_string(&mut raw)
                .map_err(EngineError::Io)?;
        }
        Some(path) => {
            raw = fs::read_to_string(path)?;
        }
    }
    let parsed: serde_json::Value = serde_json::from_str(&raw)
        .map_err(|error| EngineError::Validation(format!("JSON 解析失败：{error}")))?;
    let value = Value::from_json(&parsed);
    if !value.is_object() {
        return Err(EngineError::Validation("文档必须是 JSON 对象".into()));
    }
    Ok(value)
}

fn load_file_config(args: &Args) -> Result<FileConfig, EngineError> {
    let path = args
        .option("config")
        .map(str::to_string)
        .or_else(|| env_option("JSONLITE_CONFIG"));
    let Some(path) = path else {
        return Ok(FileConfig::default());
    };
    let raw = fs::read_to_string(&path)
        .map_err(|error| EngineError::Validation(format!("无法读取配置文件 {path}：{error}")))?;
    serde_json::from_str(&raw)
        .map_err(|error| EngineError::Validation(format!("配置文件 JSON 解析失败 {path}：{error}")))
}

fn cli_or_env(args: &Args, option: &str, env: &str) -> Option<String> {
    args.option(option)
        .map(str::to_string)
        .or_else(|| env_option(env))
}

fn parse_usize(raw: &str, label: &str) -> Result<usize, EngineError> {
    raw.trim()
        .parse::<usize>()
        .map_err(|_| EngineError::Validation(format!("{label} 需要非负整数")))
}

fn parse_u64(raw: &str, label: &str) -> Result<u64, EngineError> {
    raw.trim()
        .parse::<u64>()
        .map_err(|_| EngineError::Validation(format!("{label} 需要非负整数")))
}

fn parse_bool(raw: &str, label: &str) -> Result<bool, EngineError> {
    match raw.trim().to_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(EngineError::Validation(format!("{label} 需要 true/false"))),
    }
}

fn store_options_from_args(args: &Args, config: &FileConfig) -> Result<StoreOptions, EngineError> {
    let mut options = StoreOptions::default();
    // 1) 配置文件（改配置只需重啟，不用重新編譯）
    if let Some(value) = config.storage.cache_bytes {
        options.cache_bytes = value;
    }
    if let Some(value) = config.storage.memtable_bytes {
        options.memtable_bytes = value;
    }
    if let Some(value) = config.storage.wal_bytes {
        options.wal_bytes = value;
    }
    if let Some(value) = config.storage.blob_threshold {
        options.blob_threshold = value;
    }
    if let Some(value) = config.storage.sync_writes {
        options.sync_writes = value;
    }
    if let Some(value) = config.storage.compact_segments {
        options.compact_segments = value;
    }
    if let Some(value) = config.storage.index_save_interval_secs {
        options.index_save_interval = Duration::from_secs(value.max(1));
    }
    // 2) 環境變數 / 命令列覆蓋（CLI > ENV > 配置文件 > 預設值）
    if let Some(raw) = cli_or_env(args, "blob-threshold", "JSONLITE_BLOB_THRESHOLD") {
        options.blob_threshold = raw
            .trim()
            .parse::<i64>()
            .map_err(|_| EngineError::Validation("--blob-threshold 需要整数".into()))?;
    }
    if let Some(raw) = cli_or_env(args, "cache-bytes", "JSONLITE_CACHE_BYTES") {
        options.cache_bytes = parse_usize(&raw, "cache-bytes")?;
    }
    if let Some(raw) = cli_or_env(args, "memtable-bytes", "JSONLITE_MEMTABLE_BYTES") {
        options.memtable_bytes = parse_usize(&raw, "memtable-bytes")?;
    }
    if let Some(raw) = cli_or_env(args, "wal-bytes", "JSONLITE_WAL_BYTES") {
        options.wal_bytes = parse_usize(&raw, "wal-bytes")?;
    }
    if let Some(raw) = cli_or_env(args, "compact-segments", "JSONLITE_COMPACT_SEGMENTS") {
        options.compact_segments = parse_usize(&raw, "compact-segments")?;
    }
    if let Some(raw) = cli_or_env(args, "index-save-interval-secs", "JSONLITE_INDEX_SAVE_INTERVAL_SECS") {
        options.index_save_interval = Duration::from_secs(parse_u64(&raw, "index-save-interval-secs")?.max(1));
    }
    if let Some(raw) = env_option("JSONLITE_SYNC_WRITES") {
        options.sync_writes = parse_bool(&raw, "JSONLITE_SYNC_WRITES")?;
    }
    Ok(options)
}

fn open_store(args: &Args, config: &FileConfig) -> Result<JsonEngineStore, EngineError> {
    let options = store_options_from_args(args, config)?;
    JsonEngineStore::open(args.root(), options)
}

fn env_option(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// 解析 serve 的自动备份参数；未指定 CLI / ENV / 配置文件 backup.dir 时关闭。
fn open_backup_manager(
    args: &Args,
    store: &JsonEngineStore,
    file_config: &FileConfig,
) -> Result<Option<std::sync::Arc<BackupManager>>, EngineError> {
    let dir = args
        .option("backup-dir")
        .map(str::to_string)
        .or_else(|| env_option("JSONLITE_BACKUP_DIR"))
        .or_else(|| file_config.backup.dir.clone());
    let Some(dir) = dir else {
        return Ok(None);
    };
    let interval_raw = args
        .option("backup-interval")
        .map(str::to_string)
        .or_else(|| env_option("JSONLITE_BACKUP_INTERVAL"))
        .or_else(|| env_option("JSONLITE_BACKUP_INTERVAL_SECS"))
        .or_else(|| file_config.backup.interval_secs.map(|value| value.to_string()))
        .unwrap_or_else(|| "300".to_string());
    let interval_secs = backup::parse_interval_secs(&interval_raw)?;
    let keep_raw = args
        .option("backup-keep")
        .map(str::to_string)
        .or_else(|| env_option("JSONLITE_BACKUP_KEEP"))
        .or_else(|| file_config.backup.keep.map(|value| value.to_string()))
        .unwrap_or_else(|| "7".to_string());
    let keep = parse_usize(&keep_raw, "--backup-keep")?;
    let config = BackupConfig::new(dir, interval_secs, keep)?;
    Ok(Some(BackupManager::new(store.clone(), config)?))
}

fn usage() -> &'static str {
    "用法：jsonlite [--root <目录>] [--config <配置文件.json>] <命令> [参数...]\n\
     （也可用環境變數 JSONLITE_CONFIG 指定配置文件；CLI > ENV > 配置文件 > 內建預設）\n\
     数据命令：\n\
       stats                                              引擎统计\n\
       tables                                             列出表\n\
       read-table <表>                                    表结构\n\
       column-names <表>                                  列名\n\
       create-table <表> --columns a,b [--unique a]       建表\n\
       add-column <表> <列>                               加列\n\
       create-index <表> <列> [--unique]                  建索引\n\
       drop-table <表>                                    删表\n\
       get <表> <doc_id> [--resolve-blobs]                读文档\n\
       put <表> [doc_id] [--file 路径|-]                  写入（缺省 _id 自动生成）\n\
       update <表> <doc_id> [--file 路径|-]               局部更新\n\
       delete <表> <doc_id>                               删除\n\
       find <表> [--query JSON] [--sort-by 列] [--reverse] [--limit N] [--offset N] [--resolve-blobs]\n\
       count <表> [--query JSON]                          计数\n\
       aggregate <表> <列> [--agg sum] [--query JSON]     单列聚合\n\
       group <表> <分组列> <聚合列> [--agg sum]           分组聚合\n\
       expr <表达式> --file 路径|-                        安全表达式求值\n\
       export <表> --file 路径 [--query JSON]             导出 JSON 数组\n\
       import <表> --file 路径                            导入 JSON 数组\n\
       flush                                              刷盘\n\
       compact                                            合并 Segment\n\
       serve [--http 127.0.0.1:8787]                      启动内置 HTTP API（仅 /api/*）\n\
             [--backup-dir 目录] [--backup-interval 300|5m] [--backup-keep 7]\n\
             [--databases-dir 目录]\n\
                                                            多数据库目录启用 /api/databases 与 /api/db/{name}/*\n\
                                                            启用内建自动备份（每轮在线快照）\n\
     维护命令（不打开引擎）：\n\
       fsck                                               自检\n\
       repair                                             修复 manifest/WAL\n\
       backup --to <目录>                                 备份\n\
       restore <备份目录> --to <目录>                     恢复"
}

fn run() -> Result<(), EngineError> {
    let args = match Args::parse(std::env::args().skip(1).collect()) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("{error}\n\n{}", usage());
            std::process::exit(2);
        }
    };
    if args.flag("help") {
        println!("{}", usage());
        return Ok(());
    }
    let file_config = load_file_config(&args)?;
    match args.command.as_str() {
        "fsck" => {
            let report = maintenance::fsck(args.root())?;
            print_value(&report);
            let ok = matches!(report.get("ok"), Some(Value::Bool(true)));
            if ok {
                return Ok(());
            }
            std::process::exit(1);
        }
        "repair" => {
            let report = maintenance::repair(args.root())?;
            print_value(&report);
            return Ok(());
        }
        "backup" => {
            let to = args
                .option("to")
                .ok_or_else(|| EngineError::Validation("backup 需要 --to 目录".into()))?;
            let path = maintenance::backup(args.root(), to)?;
            println!("backup -> {}", path.display());
            return Ok(());
        }
        "restore" => {
            let source = args.positional(0, "备份目录")?.to_string();
            let to = args
                .option("to")
                .ok_or_else(|| EngineError::Validation("restore 需要 --to 目录".into()))?;
            let path = maintenance::restore(source, to)?;
            println!("restore -> {}", path.display());
            return Ok(());
        }
        _ => {}
    }

    if args.command == "serve" {
        let raw = args
            .option("http")
            .map(str::to_string)
            .or_else(|| file_config.server.http.clone())
            .unwrap_or_else(|| "127.0.0.1:8787".to_string());
        let address = if raw.contains(':') {
            raw.to_string()
        } else {
            format!("127.0.0.1:{raw}")
        };
        let store_options = store_options_from_args(&args, &file_config)?;
        let store = JsonEngineStore::open(args.root(), store_options.clone())?;
        let databases_dir = args
            .option("databases-dir")
            .map(PathBuf::from)
            .or_else(|| env_option("JSONLITE_DATABASES_DIR").map(PathBuf::from))
            .or_else(|| file_config.server.databases_dir.clone().map(PathBuf::from));
        let manager = open_backup_manager(&args, &store, &file_config)?;
        let scheduler = match &manager {
            Some(manager) => Some(manager.start()?),
            None => None,
        };
        if let Some(manager) = &manager {
            println!(
                "auto backup enabled: dir={} interval={}s keep={}",
                manager.backup_dir().display(),
                manager.config().interval_secs,
                manager.config().keep
            );
        }
        let mut queue_config = jsonlite_engine_rs::write_queue::WriteQueueConfig::default();
        if let Some(value) = file_config.write_queue.max_commands {
            queue_config.max_commands = value;
        }
        if let Some(value) = file_config.write_queue.max_bytes {
            queue_config.max_bytes = value;
        }
        if let Some(value) = file_config.write_queue.batch_max {
            queue_config.batch_max = value;
        }
        if let Some(value) = file_config.write_queue.batch_window_ms {
            queue_config.batch_window_ms = value;
        }
        if let Some(value) = file_config.write_queue.submit_timeout_ms {
            queue_config.submit_timeout_ms = value;
        }
        if let Some(value) = args.option("write-queue-capacity") {
            queue_config.max_commands = value
                .parse::<usize>()
                .map_err(|_| EngineError::Validation("--write-queue-capacity 需要整數".into()))?;
        }
        if let Some(value) = args.option("write-queue-bytes") {
            queue_config.max_bytes = value
                .parse::<usize>()
                .map_err(|_| EngineError::Validation("--write-queue-bytes 需要整數".into()))?;
        }
        if let Some(value) = args.option("write-batch-max") {
            queue_config.batch_max = value
                .parse::<usize>()
                .map_err(|_| EngineError::Validation("--write-batch-max 需要整數".into()))?;
        }
        if let Some(value) = args.option("write-batch-window-ms") {
            queue_config.batch_window_ms = value
                .parse::<u64>()
                .map_err(|_| EngineError::Validation("--write-batch-window-ms 需要整數".into()))?;
        }
        if let Some(value) = args.option("write-queue-timeout-ms") {
            queue_config.submit_timeout_ms = value
                .parse::<u64>()
                .map_err(|_| EngineError::Validation("--write-queue-timeout-ms 需要整數".into()))?;
        }
        let result = jsonlite_engine_rs::server::serve_with_databases(
            store.clone(),
            &address,
            manager.clone(),
            queue_config,
            databases_dir,
            store_options,
        );
        if let Some(manager) = &manager {
            manager.stop();
            if let Some(handle) = scheduler {
                let _ = handle.join();
            }
        }
        let _ = store.close();
        return result;
    }

    let store = open_store(&args, &file_config)?;
    let result = dispatch_store(&args, &store);
    let closed = store.close();
    result?;
    closed?;
    Ok(())
}

fn dispatch_store(args: &Args, store: &JsonEngineStore) -> Result<(), EngineError> {
    match args.command.as_str() {
        "stats" => {
            let stats = store.stats()?;
            println!(
                "{}",
                serde_json::to_string_pretty(&stats).unwrap_or_default()
            );
        }
        "tables" => {
            for table in store.list_tables() {
                println!("{table}");
            }
        }
        "read-table" => {
            let table = args.positional(0, "表")?;
            print_value(&store.read_table(table)?);
        }
        "column-names" => {
            let table = args.positional(0, "表")?;
            print_value(&Value::Array(
                store
                    .column_names(table)?
                    .into_iter()
                    .map(Value::Str)
                    .collect(),
            ));
        }
        "create-table" => {
            let table = args.positional(0, "表")?;
            let columns = clean_list(
                args.option("columns")
                    .ok_or_else(|| EngineError::Validation("需要 --columns".into()))?,
            );
            let unique = args.option("unique").map(clean_list).unwrap_or_default();
            print_value(&store.create_table(table, &columns, &unique)?);
        }
        "add-column" => {
            let table = args.positional(0, "表")?;
            let column = args.positional(1, "列")?;
            print_value(&store.add_column(table, column)?);
        }
        "create-index" => {
            let table = args.positional(0, "表")?;
            let column = args.positional(1, "列")?;
            print_value(&store.create_index(table, column, !args.flag("unique"))?);
        }
        "drop-table" => {
            let table = args.positional(0, "表")?;
            println!("{}", store.drop_table(table)?);
        }
        "get" => {
            let table = args.positional(0, "表")?;
            let doc_id = args.positional(1, "doc_id")?;
            match store.get(table, doc_id, args.flag("resolve-blobs"))? {
                Some(document) => print_value(&document),
                None => println!("null"),
            }
        }
        "put" => {
            let table = args.positional(0, "表")?;
            let doc_id = args.positional.get(1).cloned();
            let mut document = read_document(args.option("file"))?;
            if let Some(doc_id) = doc_id {
                document.insert("_id", Value::Str(doc_id));
            }
            print_value(&store.insert(table, document)?);
        }
        "update" => {
            let table = args.positional(0, "表")?;
            let doc_id = args.positional(1, "doc_id")?;
            let document = read_document(args.option("file"))?;
            match store.update(table, doc_id, document)? {
                Some(document) => print_value(&document),
                None => println!("null"),
            }
        }
        "delete" => {
            let table = args.positional(0, "表")?;
            let doc_id = args.positional(1, "doc_id")?;
            println!("{}", store.delete(table, doc_id)?);
        }
        "find" => {
            let table = args.positional(0, "表")?;
            let query = parse_query(args.option("query"))?;
            let limit = match args.option("limit") {
                Some(raw) => Some(
                    raw.parse::<usize>()
                        .map_err(|_| EngineError::Validation("--limit 需要整数".into()))?,
                ),
                None => Some(100),
            };
            let offset = args
                .option("offset")
                .map(|raw| raw.parse::<usize>())
                .transpose()
                .map_err(|_| EngineError::Validation("--offset 需要整数".into()))?
                .unwrap_or(0);
            let records = store.find(
                table,
                query.as_ref(),
                args.option("sort-by"),
                args.flag("reverse"),
                limit,
                offset,
                args.flag("resolve-blobs"),
            )?;
            print_value(&Value::Array(records));
        }
        "count" => {
            let table = args.positional(0, "表")?;
            let query = parse_query(args.option("query"))?;
            println!("{}", store.count(table, query.as_ref())?);
        }
        "aggregate" => {
            let table = args.positional(0, "表")?;
            let column = args.positional(1, "列")?;
            let op = args.option("agg").unwrap_or("sum");
            let query = parse_query(args.option("query"))?;
            print_value(&store.aggregate(table, column, op, query.as_ref())?);
        }
        "group" => {
            let table = args.positional(0, "表")?;
            let group_column = args.positional(1, "分组列")?;
            let value_column = args.positional(2, "聚合列")?;
            let op = args.option("agg").unwrap_or("sum");
            let query = parse_query(args.option("query"))?;
            print_value(&store.group_aggregate(
                table,
                group_column,
                value_column,
                op,
                query.as_ref(),
            )?);
        }
        "expr" => {
            let expression_text = args.positional(0, "表达式")?;
            let document = read_document(args.option("file"))?;
            print_value(&expression::evaluate(expression_text, &document)?);
        }
        "export" => {
            let table = args.positional(0, "表")?;
            let path = args
                .option("file")
                .ok_or_else(|| EngineError::Validation("export 需要 --file".into()))?;
            let query = parse_query(args.option("query"))?;
            let records = store.find(
                table,
                query.as_ref(),
                None,
                false,
                None,
                0,
                args.flag("resolve-blobs"),
            )?;
            let mut raw = serde_json::to_string_pretty(
                &serde_json::Value::Array(records.iter().map(Value::to_json).collect()),
            )
            .map_err(|error| EngineError::Internal(format!("导出序列化失败：{error}")))?;
            raw.push('\n');
            fs::write(path, raw)?;
            println!("exported {} -> {}", records.len(), path);
        }
        "import" => {
            let table = args.positional(0, "表")?;
            let path = args
                .option("file")
                .ok_or_else(|| EngineError::Validation("import 需要 --file".into()))?;
            let raw = fs::read_to_string(path)?;
            let parsed: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|error| EngineError::Validation(format!("导入文件不是 JSON：{error}")))?;
            let serde_json::Value::Array(items) = parsed else {
                return Err(EngineError::Validation("导入文件必须是记录数组".into()));
            };
            let mut count = 0usize;
            for item in items {
                if !item.is_object() {
                    return Err(EngineError::Validation("导入记录必须是对象".into()));
                }
                store.insert(table, Value::from_json(&item))?;
                count += 1;
            }
            println!("imported {count}");
        }
        "flush" => {
            println!("{}", store.flush()?);
        }
        "compact" => {
            println!("{}", store.engine().compact()?);
        }
        other => return Err(EngineError::Validation(format!("未知命令：{other}"))),
    }
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("错误：{error}");
        std::process::exit(1);
    }
}
