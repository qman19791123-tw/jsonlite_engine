//! 自动备份、在线一致性快照、恢复校验与破坏性关闭恢复测试。

use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use jsonlite_engine_rs::backup::{BackupConfig, BackupManager};
use jsonlite_engine_rs::{maintenance, server, EngineConfig, JsonEngine, JsonEngineStore, StoreOptions, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "jdb-backup-{tag}-{}",
        uuid::Uuid::new_v4().simple()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn columns(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| item.to_string()).collect()
}

fn long_body() -> String {
    "長文本履歷內容".repeat(80)
}

fn sample_store(root: &Path) -> JsonEngineStore {
    let store = JsonEngineStore::open(root, StoreOptions::default()).unwrap();
    store
        .create_table("docs", &columns(&["name", "body"]), &[])
        .unwrap();
    for index in 0..25 {
        store
            .insert(
                "docs",
                Value::object([
                    ("_id", Value::Str(format!("d{index}"))),
                    ("name", Value::Str(format!("文檔{index}"))),
                    ("body", Value::Str(long_body())),
                ]),
            )
            .unwrap();
    }
    store.delete("docs", "d5").unwrap();
    store
}

#[test]
fn 在线备份包含未刷盘wal与blob并可还原文档() {
    let base = temp_dir("online");
    let root = base.join("data");
    let backups = base.join("backups");
    fs::create_dir_all(&root).unwrap();
    let store = sample_store(&root);

    // 不手动 flush：文档仍在 MemTable + WAL 中，备份必须包含当前 WAL。
    let manager = BackupManager::new(
        store.clone(),
        BackupConfig::new(&backups, 3600, 3).unwrap(),
    )
    .unwrap();
    let record = manager.run_once("manual").unwrap();
    assert_eq!(record.collections.get("docs"), Some(&24));
    assert!(record.blob_files >= 24, "blob_files={}", record.blob_files);
    assert!(record.wal_file.starts_with("wal/"));
    assert!(Path::new(&record.path).join("backup-manifest.json").is_file());
    assert!(Path::new(&record.path).join("manifest.json").is_file());
    assert!(Path::new(&record.path).join("blobs/docs").is_dir());

    // 备份之后再写入的数据不应出现在备份里。
    store
        .insert(
            "docs",
            Value::object([
                ("_id", Value::Str("after-backup".into())),
                ("name", Value::Str("備份後新增".into())),
                ("body", Value::Str(long_body())),
            ]),
        )
        .unwrap();

    // 还原到隔离目录并校验 fsck、记录数与 blob 正文。
    let restored = base.join("restored");
    maintenance::restore(&record.path, &restored).unwrap();
    let report = maintenance::fsck(&restored).unwrap();
    assert_eq!(report.get("ok"), Some(&Value::Bool(true)), "{report:?}");
    let restored_store = JsonEngineStore::open(&restored, StoreOptions::default()).unwrap();
    assert_eq!(restored_store.count("docs", None).unwrap(), 24);
    assert!(restored_store.get("docs", "d5", false).unwrap().is_none());
    assert!(restored_store
        .get("docs", "after-backup", false)
        .unwrap()
        .is_none());
    let doc = restored_store.get("docs", "d0", true).unwrap().unwrap();
    assert_eq!(doc.get("body").unwrap().as_str(), Some(long_body().as_str()));

    // 内建校验接口同样能还原并通过 fsck。
    let verified = manager.verify_backup(None).unwrap();
    assert_eq!(verified.get("verified"), Some(&Value::Bool(true)), "{verified:?}");

    restored_store.close().unwrap();
    store.close().unwrap();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn 备份目录不能在数据目录内且保留策略删除最旧备份() {
    let base = temp_dir("retention");
    let root = base.join("data");
    fs::create_dir_all(&root).unwrap();
    let store = sample_store(&root);
    // 数据目录内的备份目录会被拒绝，避免备份污染数据目录。
    assert!(BackupManager::new(
        store.clone(),
        BackupConfig::new(root.join("backups"), 60, 2).unwrap(),
    )
    .is_err());

    let backups = base.join("backups");
    let manager = BackupManager::new(
        store.clone(),
        BackupConfig::new(&backups, 60, 2).unwrap(),
    )
    .unwrap();
    let first = manager.run_once("manual").unwrap();
    let second = manager.run_once("manual").unwrap();
    let third = manager.run_once("manual").unwrap();
    assert_ne!(first.name, second.name);
    assert_ne!(second.name, third.name);
    let list = manager.list_value();
    let count = list.get("count").and_then(|v| v.as_i64());
    assert_eq!(count, Some(2), "{list:?}");
    assert!(!Path::new(&first.path).exists(), "最旧备份应被清理");
    assert!(Path::new(&second.path).exists());
    assert!(Path::new(&third.path).exists());
    let entries = fs::read_dir(&backups)
        .unwrap()
        .flatten()
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("backup-"))
        .count();
    assert_eq!(entries, 2);

    store.close().unwrap();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn 后台定时备份会按间隔自动执行() {
    let base = temp_dir("scheduler");
    let root = base.join("data");
    fs::create_dir_all(&root).unwrap();
    let store = sample_store(&root);
    let manager = BackupManager::new(
        store.clone(),
        BackupConfig::new(base.join("backups"), 1, 3).unwrap(),
    )
    .unwrap();
    let handle = manager.start().unwrap();
    let mut succeeded = false;
    for _ in 0..80 {
        let status = manager.status_value();
        if status.get("successCount").and_then(|v| v.as_i64()).unwrap_or(0) >= 1 {
            succeeded = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    manager.stop();
    handle.join().unwrap();
    assert!(succeeded, "定时线程应在 1 秒间隔内完成至少一次备份");
    let status = manager.status_value();
    assert!(status.get("enabled").unwrap().as_bool().unwrap_or(false));
    assert!(status.get("lastSuccessAt").is_some());
    assert!(status.get("backupCount").and_then(|v| v.as_i64()).unwrap_or(0) >= 1);
    let last = status.get("lastBackup").unwrap();
    assert_eq!(last.get("trigger").and_then(|v| v.as_str()), Some("scheduled"));
    store.close().unwrap();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn 并发写入期间的在线备份保持事务原子性() {
    let base = temp_dir("consistent");
    let root = base.join("data");
    let backups = base.join("backups");
    fs::create_dir_all(&root).unwrap();
    let store = JsonEngineStore::open(&root, StoreOptions::default()).unwrap();
    store
        .create_table("accounts", &columns(&["a", "b"]), &[])
        .unwrap();
    let put_pair = |a: i64| {
        let b = 100 - a;
        let mut tx = store.engine().begin().unwrap();
        tx.put(
            "accounts",
            "x",
            Value::object([("a", Value::Int(a as i128)), ("b", Value::Int(0))]),
        )
        .unwrap();
        tx.put(
            "accounts",
            "y",
            Value::object([("a", Value::Int(0)), ("b", Value::Int(b as i128))]),
        )
        .unwrap();
        tx.commit().unwrap();
    };
    put_pair(0);

    let done = Arc::new(AtomicBool::new(false));
    let writer_done = Arc::clone(&done);
    let writer_store = store.clone();
    let writer = std::thread::spawn(move || {
        for round in 1..=40i64 {
            let b = 100 - round;
            let mut tx = writer_store.engine().begin().unwrap();
            tx.put(
                "accounts",
                "x",
                Value::object([("a", Value::Int(round as i128)), ("b", Value::Int(0))]),
            )
            .unwrap();
            tx.put(
                "accounts",
                "y",
                Value::object([("a", Value::Int(0)), ("b", Value::Int(b as i128))]),
            )
            .unwrap();
            // 故意让事务窗口拉长，增加备份撞上提交过程的概率。
            std::thread::sleep(Duration::from_millis(2));
            tx.commit().unwrap();
        }
        writer_done.store(true, Ordering::Release);
    });

    let manager = BackupManager::new(
        store.clone(),
        BackupConfig::new(&backups, 3600, 50).unwrap(),
    )
    .unwrap();
    let mut records = Vec::new();
    while !done.load(Ordering::Acquire) || records.len() < 6 {
        records.push(manager.run_once("manual").unwrap());
        if records.len() >= 12 {
            break;
        }
        std::thread::sleep(Duration::from_millis(3));
    }
    writer.join().unwrap();
    assert!(records.len() >= 6);

    // 每份备份恢复后，x.a + y.b 必须恒等于 100（事务要么全看到，要么全没看到）。
    for (index, record) in records.iter().enumerate() {
        assert_eq!(record.collections.get("accounts"), Some(&2));
        let restored = base.join(format!("restored-{index}"));
        maintenance::restore(&record.path, &restored).unwrap();
        let engine = JsonEngine::open(&restored, EngineConfig::default()).unwrap();
        let x = engine.get("accounts", "x").unwrap().unwrap();
        let y = engine.get("accounts", "y").unwrap().unwrap();
        let a = x.get("a").unwrap().as_i64().unwrap();
        let b = y.get("b").unwrap().as_i64().unwrap();
        assert_eq!(a + b, 100, "备份 #{} 出现跨文档撕裂：a={a} b={b}", record.name);
        engine.close().unwrap();
    }
    store.close().unwrap();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn 破坏性关闭残留半条wal时重启能恢复已提交数据并截断尾部() {
    let dir = temp_dir("crash-tail");
    let mut config = EngineConfig::default();
    config.sync_writes = true;
    {
        let engine = JsonEngine::open(&dir, config.clone()).unwrap();
        for index in 0..5 {
            engine
                .put(
                    "jobs",
                    &format!("j{index}"),
                    Value::object([("title", Value::Str(format!("職位{index}")))]),
                )
                .unwrap();
        }
        // 模拟进程被 kill -9：不刷 MemTable，但已提交 WAL 应完整落盘。
        engine.shutdown(false).unwrap();
    }
    // 人为在 WAL 尾部追加一段写了一半的记录（模拟断电）。
    let wal_dir = dir.join("wal");
    let wal_path = fs::read_dir(&wal_dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.extension().and_then(|v| v.to_str()) == Some("wal"))
        .unwrap();
    let before = fs::metadata(&wal_path).unwrap().len();
    {
        let mut file = fs::OpenOptions::new().append(true).open(&wal_path).unwrap();
        file.write_all(&[0x80, 0x00, 0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3]).unwrap();
        file.flush().unwrap();
    }
    assert!(fs::metadata(&wal_path).unwrap().len() > before);

    {
        let engine = JsonEngine::open(&dir, config.clone()).unwrap();
        // 打开时已截断尾部坏字节，文件恢复到最后一个完整事务的边界。
        assert_eq!(fs::metadata(&wal_path).unwrap().len(), before);
        assert_eq!(engine.count("jobs").unwrap(), 5);
        for index in 0..5 {
            let loaded = engine.get("jobs", &format!("j{index}")).unwrap().unwrap();
            assert_eq!(
                loaded.get("title").unwrap().as_str(),
                Some(format!("職位{index}").as_str())
            );
        }
        engine.put("jobs", "j-after", Value::object([("title", Value::Str("重啟後".into()))]))
            .unwrap();
        assert_eq!(engine.count("jobs").unwrap(), 6);
        engine.close().unwrap();
    }
    let report = maintenance::fsck(&dir).unwrap();
    assert_eq!(report.get("ok"), Some(&Value::Bool(true)), "{report:?}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn 最后一条事务被撕裂时只丢弃该事务并保留之前已提交数据() {
    let dir = temp_dir("crash-last-tx");
    let mut config = EngineConfig::default();
    config.sync_writes = true;
    {
        let engine = JsonEngine::open(&dir, config.clone()).unwrap();
        for index in 0..3 {
            engine
                .put(
                    "tasks",
                    &format!("t{index}"),
                    Value::object([("name", Value::Str(format!("任務{index}")))]),
                )
                .unwrap();
        }
        engine.shutdown(false).unwrap();
    }
    let wal_dir = dir.join("wal");
    let wal_path = fs::read_dir(&wal_dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.extension().and_then(|v| v.to_str()) == Some("wal"))
        .unwrap();
    // 破坏最后一条事务 commit 帧的最后一个字节（长度帧完整、CRC 不匹配）。
    let mut bytes = fs::read(&wal_path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    fs::write(&wal_path, &bytes).unwrap();
    {
        let engine = JsonEngine::open(&dir, config.clone()).unwrap();
        assert_eq!(engine.count("tasks").unwrap(), 2);
        assert!(engine.get("tasks", "t0").unwrap().is_some());
        assert!(engine.get("tasks", "t1").unwrap().is_some());
        assert!(engine.get("tasks", "t2").unwrap().is_none());
        engine.close().unwrap();
    }
    let report = maintenance::fsck(&dir).unwrap();
    assert_eq!(report.get("ok"), Some(&Value::Bool(true)), "{report:?}");
    let _ = fs::remove_dir_all(&dir);
}

fn http_raw(
    addr: &str,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> (u16, String, serde_json::Value) {
    let mut stream = TcpStream::connect(addr).expect("连接服务");
    let payload = body.unwrap_or("");
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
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
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((raw.as_str(), ""));
    let json: serde_json::Value = serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
    (status, head.to_string(), json)
}

#[test]
fn 无头http协议头与备份端点可用() {
    let base = temp_dir("http");
    let root = base.join("data");
    let backups = base.join("backups");
    fs::create_dir_all(&root).unwrap();
    let store = sample_store(&root);
    let manager = BackupManager::new(
        store.clone(),
        BackupConfig::new(&backups, 3600, 3).unwrap(),
    )
    .unwrap();
    let listener = server::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let serving = store.clone();
    let backup_for_server = manager.clone();
    std::thread::spawn(move || {
        let _ = server::serve_listener_with_backup(listener, serving, Some(backup_for_server));
    });

    // 所有响应（含普通数据接口）都带预留协议版本头。
    let (status, head, json) = http_raw(&addr, "GET", "/api/health", None);
    assert_eq!(status, 200);
    let lower = head.to_ascii_lowercase();
    assert!(lower.contains("x-jsonlite-protocol: http/1"), "{head}");
    assert!(lower.contains("x-jsonlite-protocol-version: 1"), "{head}");
    assert_eq!(json["data"]["protocol"]["headerValue"], "http/1");
    assert_eq!(json["data"]["backup"]["enabled"], true);

    let (status, head, _) = http_raw(&addr, "GET", "/api/tables", None);
    assert_eq!(status, 200);
    assert!(head.to_ascii_lowercase().contains("x-jsonlite-protocol: http/1"));

    let (status, _, json) = http_raw(&addr, "GET", "/api/backup/status", None);
    assert_eq!(status, 200);
    assert_eq!(json["data"]["enabled"], true);
    assert_eq!(json["data"]["successCount"], 0);

    let (status, _, json) = http_raw(&addr, "POST", "/api/backup/run", Some("{}"));
    assert_eq!(status, 200, "{json:?}");
    let name = json["data"]["name"].as_str().unwrap().to_string();
    assert!(name.starts_with("backup-"));
    assert_eq!(json["data"]["collections"]["docs"], 24);

    let (status, _, json) = http_raw(&addr, "GET", "/api/backup/status", None);
    assert_eq!(status, 200);
    assert_eq!(json["data"]["successCount"], 1);
    assert_eq!(json["data"]["backupCount"], 1);
    assert_eq!(json["data"]["lastBackup"]["name"], name);

    let (status, _, json) = http_raw(&addr, "GET", "/api/backup/list", None);
    assert_eq!(status, 200);
    assert_eq!(json["data"]["count"], 1);

    let (status, head, json) = http_raw(&addr, "POST", "/api/backup/verify", Some("{}"));
    assert_eq!(status, 200, "{json:?}");
    assert!(head.to_ascii_lowercase().contains("x-jsonlite-protocol-version: 1"));
    assert_eq!(json["data"]["verified"], true);
    assert_eq!(json["data"]["fsck"]["ok"], true);

    store.close().unwrap();
    let _ = fs::remove_dir_all(&base);
}
