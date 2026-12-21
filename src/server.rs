//! 内置 HTTP API 服务：`jsonlite serve --http 127.0.0.1:8787`。
//!
//! 只提供 `/api/*`，不托管静态文件（前端仍由现有静态服务器提供），
//! 已开启 CORS，前端可直接跨端口调用并携带 `Authorization: Bearer <token>`。
//!
//! 端点约定（响应统一 `{"ok":true,"data":...}` / `{"ok":false,"error":"..."}`）：
//!
//! ```text
//! GET    /api/health                 健康检查
//! GET    /api/stats                  引擎统计
//! GET    /api/tables                 表清单
//! GET    /api/overview               每张表的记录数
//! POST   /api/auth/login             登录（演示：只校验用户名存在）
//! GET    /api/auth/me                当前登录用户
//! POST   /api/auth/logout            注销
//! POST   /api/schema/ensure          通用表结构迁移（补表/补列/索引计划，无需改引擎重编译）
//! GET    /api/{table}                列表（query/sortBy/order/limit/offset/resolveBlobs）
//! GET    /api/{table}/{id}           读取单条
//! POST   /api/{table}                新增
//! PUT    /api/{table}/{id}           全量覆盖式更新（同 PATCH：局部合并）
//! PATCH  /api/{table}/{id}           局部更新
//! DELETE /api/{table}/{id}           删除
//! GET    /api/{table}/schema         表结构
//! GET    /api/{table}/count          计数（query）
//! GET    /api/{table}/aggregate      聚合（column/op/query）
//! GET    /api/{table}/group          分组聚合（groupBy/column/op/query）
//! GET    /api/{table}/search         全文检索（q/columns/...）
//! POST   /api/{table}/query          复杂查询（JSON body）
//! POST   /api/{table}/import         批量导入（JSON 数组）
//! ```
//!
//! 每个连接一个线程，库本身线程安全；写入由存储层串行化，符合单写者模型。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;

use crate::backup::{self, BackupManager};
use crate::errors::EngineError;
use crate::protocol::{
    protocol_header_pairs, PROTOCOL_HEADER, PROTOCOL_HEADER_VALUE, PROTOCOL_NAME, PROTOCOL_VERSION,
    PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION_HEADER_VALUE,
};
use crate::store::{BatchOp, JsonEngineStore, StoreOptions};
use crate::value::Value;
use crate::write_queue::{
    SubmitError, WriteCommand, WriteOutcome, WritePriority, WriteQueue, WriteQueueConfig,
};

/// 请求体上限（16MB）。
const MAX_BODY: usize = 16 * 1024 * 1024;

struct ServerState {
    store: JsonEngineStore,
    backup: Option<Arc<BackupManager>>,
    queue: WriteQueue,
    queue_config: WriteQueueConfig,
    store_options: StoreOptions,
    databases_dir: Option<PathBuf>,
    databases: RwLock<HashMap<String, Arc<ServerState>>>,
}

/// 绑定地址并开始服务（阻塞）。
pub fn serve(store: JsonEngineStore, addr: &str) -> Result<(), EngineError> {
    serve_with_backup(store, addr, None)
}

/// 绑定地址并启动带自动备份能力的内置 HTTP API（阻塞）。
pub fn serve_with_backup(
    store: JsonEngineStore,
    addr: &str,
    backup: Option<Arc<BackupManager>>,
) -> Result<(), EngineError> {
    serve_with_queue(store, addr, backup, WriteQueueConfig::default())
}

/// 启动带自动备份与自定义写队列配置的内置 HTTP API（阻塞）。
pub fn serve_with_queue(
    store: JsonEngineStore,
    addr: &str,
    backup: Option<Arc<BackupManager>>,
    queue_config: WriteQueueConfig,
) -> Result<(), EngineError> {
    let listener = TcpListener::bind(addr)?;
    println!(
        "jsonlite api listening on http://{addr} (root={})",
        store.root().display()
    );
    serve_listener_with_queue(listener, store, backup, queue_config)
}

/// 在已绑定的监听器上服务，便于测试（`127.0.0.1:0`）。
pub fn serve_listener(listener: TcpListener, store: JsonEngineStore) -> Result<(), EngineError> {
    serve_listener_with_backup(listener, store, None)
}

/// 在已绑定的监听器上服务，并挂载自动备份管理器。
pub fn serve_listener_with_backup(
    listener: TcpListener,
    store: JsonEngineStore,
    backup: Option<Arc<BackupManager>>,
) -> Result<(), EngineError> {
    serve_listener_with_queue(listener, store, backup, WriteQueueConfig::default())
}

/// 在已绑定的监听器上服务，使用指定写队列配置。
pub fn serve_listener_with_queue(
    listener: TcpListener,
    store: JsonEngineStore,
    backup: Option<Arc<BackupManager>>,
    queue_config: WriteQueueConfig,
) -> Result<(), EngineError> {
    serve_listener_full(listener, store, backup, queue_config, None, StoreOptions::default())
}

/// 启动支持多数据库目录（--databases-dir）与自定义存储选项的 HTTP 服务。
pub fn serve_with_databases(
    store: JsonEngineStore,
    addr: &str,
    backup: Option<Arc<BackupManager>>,
    queue_config: WriteQueueConfig,
    databases_dir: Option<PathBuf>,
    store_options: StoreOptions,
) -> Result<(), EngineError> {
    let listener = TcpListener::bind(addr)?;
    println!(
        "jsonlite api listening on http://{addr} (root={}{})",
        store.root().display(),
        databases_dir
            .as_ref()
            .map(|dir| format!(", databases={}", dir.display()))
            .unwrap_or_default()
    );
    serve_listener_full(listener, store, backup, queue_config, databases_dir, store_options)
}

fn build_server_state(
    store: JsonEngineStore,
    backup: Option<Arc<BackupManager>>,
    queue_config: WriteQueueConfig,
    store_options: StoreOptions,
    databases_dir: Option<PathBuf>,
) -> Arc<ServerState> {
    let queue = WriteQueue::start(store.clone(), queue_config.clone());
    Arc::new(ServerState {
        store,
        backup,
        queue,
        queue_config,
        store_options,
        databases_dir,
        databases: RwLock::new(HashMap::new()),
    })
}

fn serve_listener_full(
    listener: TcpListener,
    store: JsonEngineStore,
    backup: Option<Arc<BackupManager>>,
    queue_config: WriteQueueConfig,
    databases_dir: Option<PathBuf>,
    store_options: StoreOptions,
) -> Result<(), EngineError> {
    let state = build_server_state(store, backup, queue_config, store_options, databases_dir);
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let state = Arc::clone(&state);
                std::thread::spawn(move || {
                    let _ = handle(state, stream);
                });
            }
            Err(_) => continue,
        }
    }
    Ok(())
}

struct Request {
    method: String,
    path: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

fn handle(state: Arc<ServerState>, mut stream: TcpStream) -> std::io::Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let Some(request) = read_request(&mut stream)? else {
        return Ok(());
    };
    let (status, body) = route(&state, &request);
    write_response(&mut stream, status, &body)
}

fn read_request(stream: &mut TcpStream) -> std::io::Result<Option<Request>> {
    let mut buffer: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(index) = find_bytes(&buffer, b"\r\n\r\n") {
            header_end = index + 4;
            break;
        }
        if buffer.len() > 64 * 1024 {
            return Ok(None);
        }
    }
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_uppercase();
    let target = parts.next().unwrap_or("/").to_string();
    let mut headers: HashMap<String, String> = HashMap::new();
    for line in lines {
        if let Some((key, value)) = line.split_once(':') {
            headers.insert(key.trim().to_lowercase(), value.trim().to_string());
        }
    }
    let content_length = headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0)
        .min(MAX_BODY);
    let mut body = buffer[header_end..].to_vec();
    while body.len() < content_length {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);
    let (path, query) = split_target(&target);
    Ok(Some(Request {
        method,
        path,
        query,
        headers,
        body,
    }))
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn split_target(target: &str) -> (String, HashMap<String, String>) {
    match target.split_once('?') {
        Some((path, raw)) => (path.to_string(), parse_query(raw)),
        None => (target.to_string(), HashMap::new()),
    }
}

fn parse_query(raw: &str) -> HashMap<String, String> {
    let mut result = HashMap::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = match pair.split_once('=') {
            Some((key, value)) => (key, value),
            None => (pair, ""),
        };
        result.insert(decode_component(key), decode_component(value));
    }
    result
}

fn decode_component(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(value) => {
                        out.push(value);
                        index += 3;
                    }
                    Err(_) => {
                        out.push(b'%');
                        index += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            other => {
                out.push(other);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

fn ok(data: Value) -> Value {
    Value::Object(vec![
        ("ok".to_string(), Value::Bool(true)),
        ("data".to_string(), data),
    ])
}

fn fail(message: impl Into<String>) -> Value {
    Value::Object(vec![
        ("ok".to_string(), Value::Bool(false)),
        ("error".to_string(), Value::Str(message.into())),
    ])
}

fn status_of(error: &EngineError) -> u16 {
    match error {
        EngineError::Validation(_) => 400,
        EngineError::Conflict(_) | EngineError::Deadlock(_) | EngineError::Transaction(_) => 409,
        EngineError::Locked(_) | EngineError::Closed(_) => 503,
        _ => 500,
    }
}

fn error_pair(error: EngineError) -> (u16, Value) {
    (status_of(&error), fail(error.to_string()))
}

fn submit_outcome(result: Result<WriteOutcome, SubmitError>) -> (u16, Value) {
    match result {
        Ok(Ok(pair)) => pair,
        Ok(Err(error)) => error_pair(error),
        Err(error @ SubmitError::Full { .. }) => (429, fail(error.to_string())),
        Err(error @ SubmitError::Timeout { .. }) => (504, fail(error.to_string())),
        Err(SubmitError::Closed) => (503, fail("寫隊列已關閉")),
    }
}

fn queue_for_request(
    state: &ServerState,
    request: &Request,
    command: WriteCommand,
) -> Result<(u16, Value), EngineError> {
    let priority = WritePriority::parse(request.headers.get("x-write-priority").map(String::as_str));
    Ok(submit_outcome(state.queue.submit(command, priority)))
}

fn write_response(stream: &mut TcpStream, status: u16, body: &Value) -> std::io::Result<()> {
    let payload = if body.is_null() {
        Vec::new()
    } else {
        serde_json::to_vec(&body.to_json()).unwrap_or_default()
    };
    let mut head = format!(
        "HTTP/1.1 {status} {}\r\n\
         Content-Type: application/json; charset=utf-8\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Headers: Authorization, Content-Type, X-Write-Priority, {PROTOCOL_HEADER}, {PROTOCOL_VERSION_HEADER}\r\n\
         Access-Control-Allow-Methods: GET, POST, PUT, PATCH, DELETE, OPTIONS\r\n\
         Access-Control-Expose-Headers: {PROTOCOL_HEADER}, {PROTOCOL_VERSION_HEADER}, Content-Length\r\n",
        reason(status)
    );
    for (name, value) in protocol_header_pairs() {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(&format!(
        "Cache-Control: no-store\r\n\
         Connection: close\r\n\
         Content-Length: {}\r\n\r\n",
        payload.len()
    ));
    stream.write_all(head.as_bytes())?;
    stream.write_all(&payload)?;
    stream.flush()
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "OK",
    }
}

fn route(state: &ServerState, request: &Request) -> (u16, Value) {
    if request.method == "OPTIONS" {
        return (204, Value::Null);
    }
    let trimmed = request.path.trim_start_matches('/');
    let rest = trimmed.strip_prefix("api").unwrap_or(trimmed);
    let rest = rest.trim_start_matches('/');
    let segments: Vec<String> = rest
        .split('/')
        .filter(|item| !item.is_empty())
        .map(decode_component)
        .collect();
    if segments.first().map(String::as_str) == Some("databases") {
        return route_databases(state, &segments, request);
    }
    if segments.first().map(String::as_str) == Some("db") && segments.len() >= 2 {
        return route_database(state, &segments[1], &segments[2..], request);
    }
    let store = &state.store;
    let result: Result<(u16, Value), EngineError> = (|| match segments.as_slice() {
        [] => Ok((
            200,
            ok(Value::Object(vec![
                ("name".to_string(), Value::Str("jsonlite".to_string())),
                (
                    "tables".to_string(),
                    Value::Array(store.list_tables().into_iter().map(Value::Str).collect()),
                ),
            ])),
        )),
        [health] if health.as_str() == "health" => {
            let tables = Value::Array(store.list_tables().into_iter().map(Value::Str).collect());
            let protocol = Value::Object(vec![
                ("name".to_string(), Value::Str(PROTOCOL_NAME.to_string())),
                ("version".to_string(), Value::Str(PROTOCOL_VERSION.to_string())),
                ("header".to_string(), Value::Str(PROTOCOL_HEADER.to_string())),
                (
                    "headerValue".to_string(),
                    Value::Str(PROTOCOL_HEADER_VALUE.to_string()),
                ),
                (
                    "versionHeader".to_string(),
                    Value::Str(PROTOCOL_VERSION_HEADER.to_string()),
                ),
                (
                    "versionHeaderValue".to_string(),
                    Value::Str(PROTOCOL_VERSION_HEADER_VALUE.to_string()),
                ),
            ]);
            let backup_value = match &state.backup {
                Some(manager) => manager.status_value(),
                None => backup::disabled_status_value(),
            };
            Ok((
                200,
                ok(Value::Object(vec![
                    ("ok".to_string(), Value::Bool(true)),
                    ("tables".to_string(), tables),
                    ("protocol".to_string(), protocol),
                    ("backup".to_string(), backup_value),
                    ("writeQueue".to_string(), state.queue.stats()),
                ])),
            ))
        }
        [stats] if stats.as_str() == "stats" => {
            let stats = store.stats()?;
            let raw = serde_json::to_value(&stats)
                .map_err(|error| EngineError::Internal(format!("统计序列化失败：{error}")))?;
            Ok((200, ok(Value::from_json(&raw))))
        }
        [tables] if tables.as_str() == "tables" => Ok((
            200,
            ok(Value::Array(
                store.list_tables().into_iter().map(Value::Str).collect(),
            )),
        )),
        [overview] if overview.as_str() == "overview" => {
            let mut counts: Vec<(String, Value)> = Vec::new();
            for table in store.list_tables() {
                let count = store.count(&table, None)?;
                counts.push((table, Value::Int(count as i128)));
            }
            Ok((
                200,
                ok(Value::Object(vec![("counts".to_string(), Value::Object(counts))])),
            ))
        }
        [backup_tag, action] if backup_tag.as_str() == "backup" => backup_route(state, action, request),
        [schema_tag, action] if schema_tag.as_str() == "schema" && action.as_str() == "ensure" => {
            schema_ensure_route(state, request)
        }
        [batch_tag] if batch_tag.as_str() == "batch" => {
            if request.method != "POST" {
                return Ok((405, fail("仅支持 POST")));
            }
            let body = body_object(request)?;
            let raw_ops = body
                .get("ops")
                .and_then(|value| value.as_array())
                .ok_or_else(|| EngineError::Validation("缺少 ops 数组".into()))?;
            if raw_ops.is_empty() {
                return Err(EngineError::Validation("ops 不能为空".into()));
            }
            if raw_ops.len() > 500 {
                return Err(EngineError::Validation("单次批次最多 500 个操作".into()));
            }
            let mut ops: Vec<BatchOp> = Vec::with_capacity(raw_ops.len());
            for item in raw_ops {
                let Some(pairs) = item.as_object() else {
                    return Err(EngineError::Validation("ops 每项必须是对象".into()));
                };
                let get = |key: &str| -> Option<&Value> {
                    pairs.iter().find(|(k, _)| k == key).map(|(_, value)| value)
                };
                let op = get("op").and_then(|value| value.as_str()).unwrap_or("");
                let table = get("table")
                    .and_then(|value| value.as_str())
                    .ok_or_else(|| EngineError::Validation("批次操作缺少 table".into()))?
                    .to_string();
                match op {
                    "insert" => {
                        let document = get("document")
                            .cloned()
                            .ok_or_else(|| EngineError::Validation("insert 缺少 document".into()))?;
                        ops.push(BatchOp::Insert { table, document });
                    }
                    "update" => {
                        let id = get("id")
                            .and_then(batch_id_text)
                            .ok_or_else(|| EngineError::Validation("update 缺少 id".into()))?;
                        let changes = get("changes")
                            .cloned()
                            .ok_or_else(|| EngineError::Validation("update 缺少 changes".into()))?;
                        ops.push(BatchOp::Update { table, id, changes });
                    }
                    "delete" => {
                        let id = get("id")
                            .and_then(batch_id_text)
                            .ok_or_else(|| EngineError::Validation("delete 缺少 id".into()))?;
                        ops.push(BatchOp::Delete { table, id });
                    }
                    other => {
                        return Err(EngineError::Validation(format!(
                            "不支持的批次操作：{other}"
                        )))
                    }
                }
            }
            queue_for_request(state, request, WriteCommand::Batch { ops })
        }
        [queue_tag] if queue_tag.as_str() == "write-queue" => {
            Ok((200, ok(state.queue.stats())))
        }
        [queue_tag, action] if queue_tag.as_str() == "write-queue" && action.as_str() == "stats" => {
            Ok((200, ok(state.queue.stats())))
        }
        [search_tag, action] if search_tag.as_str() == "search" && action.as_str() == "reindex" => {
            Ok((200, ok(store.rebuild_search()?)))
        }
        [table] => match request.method.as_str() {
            "GET" => list_records(store, table, &request.query),
            "POST" => {
                let document = body_object(request)?;
                queue_for_request(
                    state,
                    request,
                    WriteCommand::Insert {
                        table: table.clone(),
                        document,
                    },
                )
            }
            _ => Ok((405, fail("不支持的 HTTP 方法"))),
        },
        [table, second] => match second.as_str() {
            "schema" => Ok((200, ok(store.read_table(table)?))),
            "count" => {
                let query = query_value(&request.query)?;
                let count = store.count(table, query.as_ref())?;
                Ok((200, ok(Value::Int(count as i128))))
            }
            "aggregate" => {
                let column = required(&request.query, "column")?;
                let op = request.query.get("op").map(String::as_str).unwrap_or("sum");
                let query = query_value(&request.query)?;
                Ok((200, ok(store.aggregate(table, &column, op, query.as_ref())?)))
            }
            "group" => {
                let group_by = required(&request.query, "groupBy")?;
                let column = required(&request.query, "column")?;
                let op = request.query.get("op").map(String::as_str).unwrap_or("sum");
                let query = query_value(&request.query)?;
                Ok((
                    200,
                    ok(store.group_aggregate(
                        table,
                        &group_by,
                        &column,
                        op,
                        query.as_ref(),
                    )?),
                ))
            }
            "search" => search_records(store, table, &request.query),
            "query" => {
                let body = body_object(request)?;
                let body_query = body.get("query").cloned();
                let sort_by = body.get("sortBy").and_then(|value| value.as_str());
                let reverse = body
                    .get("order")
                    .and_then(|value| value.as_str())
                    .map(|value| value == "desc")
                    .unwrap_or(false);
                let limit = body
                    .get("limit")
                    .and_then(|value| value.as_i128())
                    .map(|value| value.max(0) as usize)
                    .or(Some(50));
                let offset = body
                    .get("offset")
                    .and_then(|value| value.as_i128())
                    .map(|value| value.max(0) as usize)
                    .unwrap_or(0);
                let resolve = body
                    .get("resolveBlobs")
                    .and_then(|value| value.as_bool())
                    .unwrap_or(false);
                let total = store.count(table, body_query.as_ref())?;
                let items = store.find(
                    table,
                    body_query.as_ref(),
                    sort_by,
                    reverse,
                    limit,
                    offset,
                    resolve,
                )?;
                Ok((200, ok(list_payload(total, items, None))))
            }
            "import" => {
                let body = body_value(request)?;
                let Value::Array(items) = body else {
                    return Err(EngineError::Validation("导入内容必须是 JSON 数组".into()));
                };
                if items.iter().any(|item| !item.is_object()) {
                    return Err(EngineError::Validation("导入记录必须是对象".into()));
                }
                queue_for_request(
                    state,
                    request,
                    WriteCommand::Import {
                        table: table.clone(),
                        items,
                    },
                )
            }
            other => record_route(state, table, other, request),
        },
        _ => Ok((404, fail("未知接口"))),
    })();
    match result {
        Ok(pair) => pair,
        Err(error) => error_pair(error),
    }
}

/// 自动备份无头 HTTP 路由：
/// `GET /api/backup/status`、`GET /api/backup/list`、`POST /api/backup/run`、
/// `POST /api/backup/verify`。所有响应由 [`write_response`] 统一带协议版本头。
fn backup_route(
    state: &ServerState,
    action: &str,
    request: &Request,
) -> Result<(u16, Value), EngineError> {
    let method = request.method.as_str();
    match (method, action) {
        ("GET", "status") => {
            let value = match &state.backup {
                Some(manager) => manager.status_value(),
                None => backup::disabled_status_value(),
            };
            Ok((200, ok(value)))
        }
        ("GET", "list") => {
            let value = match &state.backup {
                Some(manager) => manager.list_value(),
                None => {
                    let payload = serde_json::json!({
                        "backupDir": null,
                        "keep": null,
                        "count": 0,
                        "backups": [],
                    });
                    Value::from_json(&payload)
                }
            };
            Ok((200, ok(value)))
        }
        ("POST", "run") => {
            let Some(manager) = state.backup.as_ref() else {
                return Err(EngineError::Validation(
                    "自动备份未启用：启动 serve 时请配置 --backup-dir 或 JSONLITE_BACKUP_DIR".into(),
                ));
            };
            let record = manager.run_once("manual")?;
            let raw = serde_json::to_value(&record)
                .map_err(|error| EngineError::Internal(format!("备份结果序列化失败：{error}")))?;
            Ok((200, ok(Value::from_json(&raw))))
        }
        ("POST", "verify") => {
            let Some(manager) = state.backup.as_ref() else {
                return Err(EngineError::Validation(
                    "自动备份未启用：无法校验备份".into(),
                ));
            };
            let name = if request.body.is_empty() {
                request.query.get("name").cloned()
            } else {
                let body = body_object(request)?;
                body.get("name")
                    .and_then(|value| value.as_str())
                    .map(str::to_string)
                    .or_else(|| request.query.get("name").cloned())
            };
            let report = manager.verify_backup(name.as_deref())?;
            Ok((200, ok(report)))
        }
        _ => Ok((404, fail("未知备份接口"))),
    }
}

fn validate_database_name(name: &str) -> Result<String, EngineError> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || !trimmed
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    {
        return Err(EngineError::Validation(
            "数据库名称仅支持字母、数字、下划线和短横线，长度 1-64".into(),
        ));
    }
    Ok(trimmed.to_string())
}

fn database_root(state: &ServerState, name: &str) -> Result<PathBuf, EngineError> {
    let dir = state.databases_dir.as_ref().ok_or_else(|| {
        EngineError::Validation("未启用多数据库：启动 serve 时请配置 --databases-dir".into())
    })?;
    Ok(dir.join(name))
}

fn get_database_state(
    state: &ServerState,
    name: &str,
) -> Result<Option<Arc<ServerState>>, EngineError> {
    let name = validate_database_name(name)?;
    if name == "default" {
        return Ok(None);
    }
    let existing = { state.databases.read().get(&name).cloned() };
    if let Some(found) = existing {
        return Ok(Some(found));
    }
    let root = database_root(state, &name)?;
    if !root.join("manifest.json").exists() {
        return Ok(None);
    }
    let store = JsonEngineStore::open(&root, state.store_options.clone())?;
    let db_state = build_server_state(
        store,
        None,
        state.queue_config.clone(),
        state.store_options.clone(),
        None,
    );
    state.databases.write().insert(name, db_state.clone());
    Ok(Some(db_state))
}

fn route_database(state: &ServerState, name: &str, tail: &[String], request: &Request) -> (u16, Value) {
    if tail.is_empty() {
        return (
            200,
            ok(Value::Object(vec![(
                "database".to_string(),
                Value::Str(name.to_string()),
            )])),
        );
    }
    let sub = Request {
        method: request.method.clone(),
        path: format!("/api/{}", tail.join("/")),
        query: request.query.clone(),
        headers: request.headers.clone(),
        body: request.body.clone(),
    };
    if name == "default" {
        return route(state, &sub);
    }
    match get_database_state(state, name) {
        Ok(Some(target)) => route(&target, &sub),
        Ok(None) => error_pair(EngineError::Validation(format!("数据库不存在：{name}"))),
        Err(error) => error_pair(error),
    }
}

fn route_databases(
    state: &ServerState,
    segments: &[String],
    request: &Request,
) -> (u16, Value) {
    let result: Result<(u16, Value), EngineError> = (|| match (request.method.as_str(), segments) {
        ("GET", [tag]) if tag.as_str() == "databases" => {
            let mut names: Vec<String> = Vec::new();
            if let Some(dir) = &state.databases_dir {
                if let Ok(entries) = std::fs::read_dir(dir) {
                    for entry in entries.flatten() {
                        if entry.path().join("manifest.json").exists() {
                            if let Some(name) = entry.file_name().to_str() {
                                names.push(name.to_string());
                            }
                        }
                    }
                }
            }
            for name in state.databases.read().keys() {
                if !names.contains(name) {
                    names.push(name.clone());
                }
            }
            names.sort();
            names.dedup();
            let mut items: Vec<Value> = vec![Value::Object(vec![
                ("name".to_string(), Value::Str("default".to_string())),
                (
                    "root".to_string(),
                    Value::Str(state.store.root().display().to_string()),
                ),
                ("isDefault".to_string(), Value::Bool(true)),
            ])];
            for name in names {
                if name == "default" {
                    continue;
                }
                let root = database_root(state, &name)
                    .map(|path| path.display().to_string())
                    .unwrap_or_default();
                items.push(Value::Object(vec![
                    ("name".to_string(), Value::Str(name)),
                    ("root".to_string(), Value::Str(root)),
                    ("isDefault".to_string(), Value::Bool(false)),
                ]));
            }
            Ok((200, ok(Value::Array(items))))
        }
        ("POST", [tag]) if tag.as_str() == "databases" => {
            if state.databases_dir.is_none() {
                return Err(EngineError::Validation(
                    "未启用多数据库：启动 serve 时请配置 --databases-dir".into(),
                ));
            }
            let body = body_object(request)?;
            let raw_name = body
                .get("name")
                .and_then(|value| value.as_str())
                .ok_or_else(|| EngineError::Validation("缺少数据库名称 name".into()))?;
            let name = validate_database_name(raw_name)?;
            if name == "default" {
                return Err(EngineError::Conflict("default 是默认数据库名称".into()));
            }
            if state.databases.read().contains_key(&name)
                || database_root(state, &name)?.join("manifest.json").exists()
            {
                return Err(EngineError::Conflict(format!("数据库已存在：{name}")));
            }
            let root = database_root(state, &name)?;
            std::fs::create_dir_all(&root)?;
            let store = JsonEngineStore::open(&root, state.store_options.clone())?;
            let db_state = build_server_state(
                store,
                None,
                state.queue_config.clone(),
                state.store_options.clone(),
                None,
            );
            let tables: Vec<Value> = db_state
                .store
                .list_tables()
                .into_iter()
                .map(Value::Str)
                .collect();
            state.databases.write().insert(name.clone(), db_state);
            Ok((
                201,
                ok(Value::Object(vec![
                    ("name".to_string(), Value::Str(name)),
                    (
                        "root".to_string(),
                        Value::Str(root.display().to_string()),
                    ),
                    ("tables".to_string(), Value::Array(tables)),
                ])),
            ))
        }
        ("DELETE", [tag, raw_name]) if tag.as_str() == "databases" => {
            let name = validate_database_name(raw_name)?;
            if name == "default" {
                return Err(EngineError::Validation("不能删除 default 默认数据库".into()));
            }
            let root = database_root(state, &name)?;
            let removed = { state.databases.write().remove(&name) };
            if removed.is_none() && !root.exists() {
                return Err(EngineError::Validation(format!("数据库不存在：{name}")));
            }
            if let Some(db) = removed {
                let _ = db.store.close();
            }
            if root.exists() {
                std::fs::remove_dir_all(&root)?;
            }
            Ok((
                200,
                ok(Value::Object(vec![
                    ("deleted".to_string(), Value::Bool(true)),
                    ("name".to_string(), Value::Str(name)),
                ])),
            ))
        }
        _ => Ok((404, fail("未知数据库接口"))),
    })();
    result.unwrap_or_else(error_pair)
}

fn schema_string_list(value: Option<&Value>) -> Vec<String> {
    let mut result: Vec<String> = Vec::new();
    if let Some(Value::Array(items)) = value {
        for item in items {
            if let Some(text) = item.as_str() {
                let trimmed = text.trim();
                if !trimmed.is_empty() && !result.iter().any(|existing| existing == trimmed) {
                    result.push(trimmed.to_string());
                }
            }
        }
    }
    result
}

/// 通用 DDL 接口：`POST /api/schema/ensure`
/// 请求体：`{"tables":[{"name":"users","columns":["id","username"],"unique":["username"],
/// "index":["role"],"order":["createdAt"],"text":[]}]}`
/// 只补表/补列/更新索引计划，不写业务种子数据。业务 schema 由应用层管理，引擎无需重新编译。
fn schema_ensure_route(
    state: &ServerState,
    request: &Request,
) -> Result<(u16, Value), EngineError> {
    if request.method != "POST" {
        return Ok((405, fail("仅支持 POST")));
    }
    let body = body_object(request)?;
    let store = &state.store;
    let specs = body
        .get("tables")
        .and_then(|value| value.as_array())
        .ok_or_else(|| EngineError::Validation("缺少 tables 数组".into()))?;
    let mut report: Vec<Value> = Vec::new();
    let mut search_plan_changed = false;
    for spec in specs {
        let Some(pairs) = spec.as_object() else {
            return Err(EngineError::Validation("tables 每项必须是对象".into()));
        };
        let name = pairs
            .iter()
            .find(|(key, _)| key == "name")
            .and_then(|(_, value)| value.as_str())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| EngineError::Validation("表定义缺少 name".into()))?
            .to_string();
        let get = |key: &str| -> Option<&Value> {
            pairs.iter().find(|(k, _)| k == key).map(|(_, value)| value)
        };
        let columns = schema_string_list(get("columns"));
        if columns.is_empty() {
            return Err(EngineError::Validation(format!("表 {name} 缺少 columns")));
        }
        let unique = schema_string_list(get("unique"));
        let index = schema_string_list(get("index"));
        let order = schema_string_list(get("order"));
        let text = schema_string_list(get("text"));
        let existed = store.has_table(&name);
        let mut added: Vec<Value> = Vec::new();
        if existed {
            let existing: std::collections::HashSet<String> =
                store.column_names(&name)?.into_iter().collect();
            for column in &columns {
                if !existing.contains(column) {
                    store.add_column(&name, column)?;
                    added.push(Value::Str(column.clone()));
                }
            }
        } else {
            store.create_table(&name, &columns, &unique)?;
            added = columns.iter().map(|column| Value::Str(column.clone())).collect();
        }
        if !index.is_empty() {
            store.set_index_plan(&name, &index);
        }
        if !order.is_empty() {
            store.set_order_plan(&name, &order);
        }
        if store.set_text_plan(&name, &text) {
            search_plan_changed = true;
        }
        report.push(Value::Object(vec![
            ("table".to_string(), Value::Str(name)),
            ("created".to_string(), Value::Bool(!existed)),
            ("columnsAdded".to_string(), Value::Array(added)),
        ]));
    }
    if search_plan_changed {
        store.rebuild_search()?;
    }
    // 依 schema 計畫預熱索引（含排序 / 範圍索引），避免第一個查詢踩到冷索引建置
    store.start_warmup(false);
    Ok((
        200,
        ok(Value::Object(vec![(
            "tables".to_string(),
            Value::Array(report),
        )])),
    ))
}

fn record_route(
    state: &ServerState,
    table: &str,
    record_id: &str,
    request: &Request,
) -> Result<(u16, Value), EngineError> {
    let store = &state.store;
    match request.method.as_str() {
        "GET" => {
            let resolve = request
                .query
                .get("resolveBlobs")
                .map(|value| value == "true" || value == "1")
                .unwrap_or(false);
            match store.get(table, record_id, resolve)? {
                Some(document) => Ok((200, ok(document))),
                None => Ok((404, fail(format!("记录不存在：{record_id}")))),
            }
        }
        "PUT" | "PATCH" => {
            let changes = body_object(request)?;
            queue_for_request(
                state,
                request,
                WriteCommand::Update {
                    table: table.to_string(),
                    id: record_id.to_string(),
                    changes,
                },
            )
        }
        "DELETE" => queue_for_request(
            state,
            request,
            WriteCommand::Delete {
                table: table.to_string(),
                id: record_id.to_string(),
            },
        ),
        _ => Ok((405, fail("不支持的 HTTP 方法"))),
    }
}

fn list_records(
    store: &JsonEngineStore,
    table: &str,
    params: &HashMap<String, String>,
) -> Result<(u16, Value), EngineError> {
    let query = query_value(params)?;
    let sort_by = params.get("sortBy").map(String::as_str);
    let reverse = params
        .get("order")
        .map(|value| value == "desc")
        .unwrap_or(false);
    let limit = parse_limit(params)?;
    let offset = parse_offset(params)?;
    let resolve = params
        .get("resolveBlobs")
        .map(|value| value == "true" || value == "1")
        .unwrap_or(false);
    let total = store.count(table, query.as_ref())?;
    let fields = parse_fields(params);
    let cursor = params.get("cursor").map(String::as_str);
    let items = if let Some(fields) = fields.as_deref() {
        store.find_projected_cursor(
            table,
            query.as_ref(),
            sort_by,
            reverse,
            limit,
            offset,
            resolve,
            fields,
            cursor,
        )?
    } else {
        store.find_cursor(
            table,
            query.as_ref(),
            sort_by,
            reverse,
            limit,
            offset,
            resolve,
            cursor,
        )?
    };
    let next_cursor = next_cursor_value(&items, sort_by);
    Ok((200, ok(list_payload(total, items, next_cursor))))
}

fn search_records(
    store: &JsonEngineStore,
    table: &str,
    params: &HashMap<String, String>,
) -> Result<(u16, Value), EngineError> {
    let keyword = params.get("q").cloned().unwrap_or_default();
    let columns: Vec<String> = params
        .get("columns")
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_else(|| vec!["title".to_string(), "content".to_string()]);
    let query = query_value(params)?;
    let sort_by = params.get("sortBy").map(String::as_str);
    let reverse = params
        .get("order")
        .map(|value| value == "desc")
        .unwrap_or(false);
    let limit = parse_limit(params)?;
    let offset = parse_offset(params)?;
    let resolve = params
        .get("resolveBlobs")
        .map(|value| value == "true" || value == "1")
        .unwrap_or(false);
    let fields = parse_fields(params);
    let cursor = params.get("cursor").map(String::as_str);
    let (total, items) = if let Some(fields) = fields.as_deref() {
        store.search_text_projected_cursor(
            table,
            &keyword,
            &columns,
            query.as_ref(),
            sort_by,
            reverse,
            limit,
            offset,
            resolve,
            fields,
            cursor,
        )?
    } else {
        store.search_text_cursor(
            table,
            &keyword,
            &columns,
            query.as_ref(),
            sort_by,
            reverse,
            limit,
            offset,
            resolve,
            cursor,
        )?
    };
    let next_cursor = next_cursor_value(&items, sort_by);
    Ok((200, ok(list_payload(total, items, next_cursor))))
}

/// 解析可选的字段投影参数 `fields=col1,col2`，用于统计 / 聚合场景减少传输量。
fn parse_fields(params: &HashMap<String, String>) -> Option<Vec<String>> {
    let raw = params.get("fields")?;
    let fields: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .collect();
    if fields.is_empty() {
        None
    } else {
        Some(fields)
    }
}

fn list_payload(total: usize, items: Vec<Value>, next_cursor: Option<String>) -> Value {
    let mut pairs = vec![
        ("total".to_string(), Value::Int(total as i128)),
        ("items".to_string(), Value::Array(items)),
    ];
    if let Some(cursor) = next_cursor {
        pairs.push(("nextCursor".to_string(), Value::Str(cursor)));
    } else {
        pairs.push(("nextCursor".to_string(), Value::Null));
    }
    Value::Object(pairs)
}

/// 由本頁最後一筆的排序值與 _id 產生下一頁 keyset cursor。
fn next_cursor_value(items: &[Value], sort_by: Option<&str>) -> Option<String> {
    let sort_by = sort_by?;
    let last = items.last()?;
    let value = last.get(sort_by).cloned().unwrap_or(Value::Null);
    let id = last.get("_id").and_then(|item| item.as_str())?.to_string();
    let payload = serde_json::json!({"v": value.to_json(), "id": id});
    Some(payload.to_string())
}

fn parse_limit(params: &HashMap<String, String>) -> Result<Option<usize>, EngineError> {
    match params.get("limit") {
        None => Ok(Some(50)),
        Some(raw) => raw
            .parse::<usize>()
            .map(|value| if value == 0 { None } else { Some(value) })
            .map_err(|_| EngineError::Validation("limit 需要非负整数".into())),
    }
}

fn parse_offset(params: &HashMap<String, String>) -> Result<usize, EngineError> {
    match params.get("offset") {
        None => Ok(0),
        Some(raw) => raw
            .parse::<usize>()
            .map_err(|_| EngineError::Validation("offset 需要非负整数".into())),
    }
}

fn required(params: &HashMap<String, String>, key: &str) -> Result<String, EngineError> {
    params
        .get(key)
        .cloned()
        .ok_or_else(|| EngineError::Validation(format!("缺少参数：{key}")))
}

fn query_value(params: &HashMap<String, String>) -> Result<Option<Value>, EngineError> {
    match params.get("query") {
        None => Ok(None),
        Some(raw) if raw.is_empty() => Ok(None),
        Some(raw) => {
            let parsed: serde_json::Value = serde_json::from_str(raw).map_err(|error| {
                EngineError::Validation(format!("query 不是合法 JSON：{error}"))
            })?;
            Ok(Some(Value::from_json(&parsed)))
        }
    }
}

fn body_value(request: &Request) -> Result<Value, EngineError> {
    let parsed: serde_json::Value = serde_json::from_slice(&request.body)
        .map_err(|error| EngineError::Validation(format!("请求体不是合法 JSON：{error}")))?;
    Ok(Value::from_json(&parsed))
}

fn batch_id_text(value: &Value) -> Option<String> {
    match value {
        Value::Str(text) => Some(text.clone()),
        Value::Int(number) => Some(number.to_string()),
        Value::Float(number) => Some(format!("{number}")),
        _ => None,
    }
}

fn body_object(request: &Request) -> Result<Value, EngineError> {
    let value = body_value(request)?;
    if !value.is_object() {
        return Err(EngineError::Validation("请求体必须是 JSON 对象".into()));
    }
    Ok(value)
}

/// 测试辅助：绑定本地随机端口。
pub fn bind(addr: &str) -> std::io::Result<TcpListener> {
    TcpListener::bind(addr)
}
