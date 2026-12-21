//! 通用内置 HTTP API（`src/server.rs`）集成测试。
//! 引擎不内置任何业务表/字段/种子，测试自行通过通用 schema API 建表并写入数据。

use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;

use jsonlite_engine_rs::server;
use jsonlite_engine_rs::{JsonEngineStore, StoreOptions};

fn temp_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "jdb-server-{}",
        uuid::Uuid::new_v4().simple()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn http(
    addr: &str,
    method: &str,
    path: &str,
    body: Option<&str>,
    token: Option<&str>,
) -> (u16, serde_json::Value) {
    let mut stream = TcpStream::connect(addr).expect("连接服务");
    let payload = body.unwrap_or("");
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if !payload.is_empty() {
        request.push_str("Content-Type: application/json\r\n");
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n{payload}", payload.len()));
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let status: u16 = raw
        .split_whitespace()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .expect("解析状态码");
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or("");
    let json: serde_json::Value = serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
    (status, json)
}

#[test]
fn rest_api_覆盖主要端点() {
    let dir = temp_dir();
    let store = JsonEngineStore::open(&dir, StoreOptions::default()).unwrap();
    let listener = server::bind("127.0.0.1:0").expect("绑定端口");
    let addr = listener.local_addr().unwrap().to_string();
    let serving = store.clone();
    std::thread::spawn(move || {
        let _ = server::serve_listener(listener, serving);
    });

    // 通用 schema ensure：建表、索引计划、全文计划都由调用方提供
    let schema_body = r#"{
        "tables": [
            {"name":"matches","columns":["id","status","score"],"unique":[],"index":["status"],"order":["score"]},
            {"name":"tasks","columns":["id","title","status"],"unique":[]},
            {"name":"notes","columns":["id","title","content"],"unique":[],"text":["title","content"]}
        ]
    }"#;
    let (status, _) = http(&addr, "POST", "/api/schema/ensure", Some(schema_body), None);
    assert_eq!(status, 200);

    for index in 1..=9 {
        let state = if index <= 5 { "pending" } else { "done" };
        let doc = format!(
            "{{\"_id\":\"m{index}\",\"id\":{index},\"status\":\"{state}\",\"score\":{}}}",
            index * 10
        );
        let (status, _) = http(&addr, "POST", "/api/matches", Some(&doc), None);
        assert_eq!(status, 201);
    }
    let note = "{\"_id\":\"n1\",\"id\":1,\"title\":\"alpha guide\",\"content\":\"full text search\"}";
    let (status, _) = http(&addr, "POST", "/api/notes", Some(note), None);
    assert_eq!(status, 201);

    // 健康检查与表清单
    let (status, json) = http(&addr, "GET", "/api/health", None, None);
    assert_eq!(status, 200);
    assert_eq!(json["ok"], true);
    let tables = json["data"]["tables"].as_array().unwrap();
    assert!(tables.iter().any(|item| item == "matches"));
    assert!(tables.iter().any(|item| item == "notes"));

    // 列表 + 排序 + 分页
    let (status, json) = http(
        &addr,
        "GET",
        "/api/matches?limit=2&sortBy=score&order=desc",
        None,
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(json["data"]["total"], 9);
    let items = json["data"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    let first = items[0]["score"].as_f64().unwrap();
    let second = items[1]["score"].as_f64().unwrap();
    assert!(first >= second);

    // 计数（含查询条件）
    let (status, json) = http(
        &addr,
        "GET",
        "/api/matches/count?query={\"status\":\"pending\"}",
        None,
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(json["data"], 5);

    // 聚合
    let (status, json) = http(&addr, "GET", "/api/matches/aggregate?column=score&op=avg", None, None);
    assert_eq!(status, 200);
    assert!(json["data"].as_f64().unwrap() > 0.0);

    // 表结构
    let (status, json) = http(&addr, "GET", "/api/matches/schema", None, None);
    assert_eq!(status, 200);
    assert!(json["data"]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item == "score"));

    // 全文检索使用 schema 提供的 text 计划
    let (status, json) = http(&addr, "GET", "/api/notes/search?q=alpha", None, None);
    assert_eq!(status, 200);
    assert_eq!(json["data"]["total"], 1);

    // 增改删
    let (status, json) = http(
        &addr,
        "POST",
        "/api/tasks",
        Some("{\"_id\":\"t-test\",\"title\":\"测试任务\",\"status\":\"todo\"}"),
        None,
    );
    assert_eq!(status, 201);
    assert_eq!(json["data"]["title"], "测试任务");

    let (status, json) = http(
        &addr,
        "PATCH",
        "/api/tasks/t-test",
        Some("{\"status\":\"done\"}"),
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(json["data"]["status"], "done");
    assert_eq!(json["data"]["title"], "测试任务");

    let (status, json) = http(&addr, "GET", "/api/tasks/t-test", None, None);
    assert_eq!(status, 200);
    assert_eq!(json["data"]["status"], "done");

    let (status, json) = http(&addr, "DELETE", "/api/tasks/t-test", None, None);
    assert_eq!(status, 200);
    assert_eq!(json["data"]["deleted"], true);
    let (status, _) = http(&addr, "GET", "/api/tasks/t-test", None, None);
    assert_eq!(status, 404);

    // 未知表 / 未知接口
    let (status, json) = http(&addr, "GET", "/api/no-such-table", None, None);
    assert_eq!(status, 200);
    assert_eq!(json["data"]["total"], 0);
    let (status, _) = http(&addr, "POST", "/api/tasks", Some("[]"), None);
    assert_eq!(status, 400);

    store.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}
