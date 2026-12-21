//! 引擎集成测试：持久化、恢复、MVCC、冲突、行锁与 compaction。

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use jsonlite_engine_rs::{EngineConfig, EngineError, JsonEngine, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "jdb-engine-{tag}-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn config() -> EngineConfig {
    EngineConfig {
        cache_bytes: 1024 * 1024,
        memtable_bytes: 1024 * 1024,
        wal_bytes: 4 * 1024 * 1024,
        sync_writes: false,
        max_document_bytes: 1024 * 1024,
        compact_segments: 8,
    }
}

fn doc(name: &str, age: i64) -> Value {
    Value::object([("name", Value::str(name)), ("age", Value::Int(age as i128))])
}

#[test]
fn 基本读写与删除() {
    let dir = temp_dir("crud");
    let engine = JsonEngine::open(&dir, config()).unwrap();

    let written = engine.put("users", "u1", doc("張偉", 32)).unwrap();
    assert_eq!(written.get("age").unwrap().as_i64(), Some(32));
    assert!(engine.exists("users", "u1").unwrap());
    assert_eq!(engine.count("users").unwrap(), 1);

    let loaded = engine.get("users", "u1").unwrap().unwrap();
    assert_eq!(loaded, doc("張偉", 32));

    assert!(engine.delete("users", "u1").unwrap());
    assert!(!engine.exists("users", "u1").unwrap());
    assert_eq!(engine.get("users", "u1").unwrap(), None);
    assert_eq!(engine.count("users").unwrap(), 0);

    assert!(matches!(
        engine.get("bad collection", "u1"),
        Err(EngineError::Validation(_))
    ));
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn wal_rotate_when_size_limit_reached() {
    let dir = temp_dir("wal-rotate");
    let mut cfg = config();
    cfg.wal_bytes = 4096;
    let engine = JsonEngine::open(&dir, cfg.clone()).unwrap();
    let payload = "x".repeat(400);
    for index in 0..40 {
        let document = Value::object([
            ("name", Value::str(format!("v{index}"))),
            ("payload", Value::str(payload.clone())),
        ]);
        engine
            .put("settings", "chat_history_test", document)
            .unwrap();
    }
    let stats = engine.stats().unwrap();
    assert!(
        stats.segments >= 1,
        "WAL 超限应触发 MemTable 刷成 Segment: {stats:?}"
    );
    assert!(
        stats.memtable_bytes < cfg.memtable_bytes,
        "应主要靠 WAL 阈值触发刷盘"
    );
    assert!(
        stats.wal_bytes <= cfg.wal_bytes as u64 + 8192,
        "活跃 WAL 大小应受限: {}",
        stats.wal_bytes
    );
    let current = engine
        .get("settings", "chat_history_test")
        .unwrap()
        .unwrap();
    assert_eq!(current.get("name").and_then(|v| v.as_str()), Some("v39"));
    let wal_files = std::fs::read_dir(dir.join("wal")).unwrap().count();
    assert_eq!(wal_files, 1, "轮转后旧 WAL 应被删除");
    engine.close().unwrap();

    let reopened = JsonEngine::open(&dir, cfg).unwrap();
    let current = reopened
        .get("settings", "chat_history_test")
        .unwrap()
        .unwrap();
    assert_eq!(current.get("name").and_then(|v| v.as_str()), Some("v39"));
    reopened.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn 关闭刷盘后重新打开可读() {
    let dir = temp_dir("persist");
    {
        let engine = JsonEngine::open(&dir, config()).unwrap();
        for index in 0..5 {
            engine
                .put("jobs", &format!("j{index}"), doc("职位", index))
                .unwrap();
        }
        engine.flush().unwrap();
        engine.close().unwrap();
    }
    {
        let engine = JsonEngine::open(&dir, config()).unwrap();
        assert_eq!(engine.count("jobs").unwrap(), 5);
        let loaded = engine.get("jobs", "j3").unwrap().unwrap();
        assert_eq!(loaded.get("age").unwrap().as_i64(), Some(3));
        let rows = engine.scan("jobs", 10, 0).unwrap();
        assert_eq!(rows.len(), 5);
        // 按 doc_id 排序，分页稳定。
        assert_eq!(rows[0].0, "j0");
        let page = engine.scan("jobs", 2, 2).unwrap();
        assert_eq!(page.len(), 2);
        assert_eq!(page[0].0, "j2");
        engine.close().unwrap();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn WAL_恢复未刷盘数据() {
    let dir = temp_dir("wal-recovery");
    {
        let engine = JsonEngine::open(&dir, config()).unwrap();
        engine.put("resumes", "r1", doc("简历", 1)).unwrap();
        engine.put("resumes", "r2", doc("简历", 2)).unwrap();
        engine.delete("resumes", "r1").unwrap();
        // 不刷写 MemTable，模拟崩溃：WAL 已提交，MemTable 丢失。
        engine.shutdown(false).unwrap();
    }
    {
        let engine = JsonEngine::open(&dir, config()).unwrap();
        assert!(!engine.exists("resumes", "r1").unwrap());
        assert!(engine.exists("resumes", "r2").unwrap());
        let loaded = engine.get("resumes", "r2").unwrap().unwrap();
        assert_eq!(loaded.get("age").unwrap().as_i64(), Some(2));
        engine.close().unwrap();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn 快照隔离() {
    let dir = temp_dir("snapshot");
    let engine = JsonEngine::open(&dir, config()).unwrap();
    engine.put("matches", "m1", doc("旧值", 1)).unwrap();

    let snapshot = engine.snapshot().unwrap();
    engine.put("matches", "m1", doc("新值", 2)).unwrap();
    engine.put("matches", "m2", doc("新增", 3)).unwrap();

    let old = snapshot.get("matches", "m1").unwrap().unwrap();
    assert_eq!(old.get("name").unwrap().as_str(), Some("旧值"));
    // 快照之后新增的文档不可见。
    assert_eq!(snapshot.get("matches", "m2").unwrap(), None);

    let fresh = engine.get("matches", "m1").unwrap().unwrap();
    assert_eq!(fresh.get("name").unwrap().as_str(), Some("新值"));
    drop(snapshot);
    engine.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn 写冲突检测() {
    let dir = temp_dir("conflict");
    let engine = JsonEngine::open(&dir, config()).unwrap();
    engine.put("feedbacks", "f1", doc("初始", 0)).unwrap();

    let mut first = engine.begin().unwrap();
    let mut second = engine.begin().unwrap();
    first.put("feedbacks", "f1", doc("甲", 1)).unwrap();
    second.put("feedbacks", "f1", doc("乙", 2)).unwrap();
    first.commit().unwrap();

    let error = second.commit().unwrap_err();
    assert!(matches!(error, EngineError::Conflict(_)), "{error}");
    let loaded = engine.get("feedbacks", "f1").unwrap().unwrap();
    assert_eq!(loaded.get("name").unwrap().as_str(), Some("甲"));
    engine.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn 事务回滚与暂存读取() {
    let dir = temp_dir("rollback");
    let engine = JsonEngine::open(&dir, config()).unwrap();
    let mut transaction = engine.begin().unwrap();
    transaction.put("tasks", "t1", doc("待办", 1)).unwrap();
    // 事务内可以读到自己暂存的写入。
    assert!(transaction.get("tasks", "t1").unwrap().is_some());
    transaction.rollback().unwrap();
    assert!(!engine.exists("tasks", "t1").unwrap());
    engine.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn 行锁死锁检测() {
    let dir = temp_dir("deadlock");
    let engine = Arc::new(JsonEngine::open(&dir, config()).unwrap());
    let result = std::thread::scope(|scope| {
        let left = Arc::clone(&engine);
        let right = Arc::clone(&engine);
        let a = scope.spawn(move || {
            let transaction = left.begin().unwrap();
            transaction
                .lock_row("locks", "x", Duration::from_secs(2))
                .unwrap();
            std::thread::sleep(Duration::from_millis(100));
            transaction
                .lock_row("locks", "y", Duration::from_secs(2))
                .map_err(|error| error.code().to_string())
        });
        let b = scope.spawn(move || {
            let transaction = right.begin().unwrap();
            transaction
                .lock_row("locks", "y", Duration::from_secs(2))
                .unwrap();
            std::thread::sleep(Duration::from_millis(100));
            transaction
                .lock_row("locks", "x", Duration::from_secs(2))
                .map_err(|error| error.code().to_string())
        });
        (a.join().unwrap(), b.join().unwrap())
    });
    let codes = [result.0.err(), result.1.err()];
    assert!(
        codes.iter().any(|code| code.as_deref() == Some("deadlock")),
        "至少一方应检测到死锁：{codes:?}"
    );
    engine.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn compaction_合并多个_segment() {
    let dir = temp_dir("compact");
    {
        let engine = JsonEngine::open(&dir, config()).unwrap();
        for index in 0..4 {
            engine
                .put("logs", &format!("l{index}"), doc("日志", index))
                .unwrap();
            engine.flush().unwrap();
        }
        // 覆盖写同一文档，旧版本应在 compaction 后消失。
        engine.put("logs", "l0", doc("日志-新", 99)).unwrap();
        engine.flush().unwrap();
        let merged = engine.compact().unwrap();
        assert_eq!(merged, 4);
        let stats = engine.stats().unwrap();
        assert_eq!(stats.segments, 1);
        assert_eq!(stats.documents, 4);
        engine.close().unwrap();
    }
    {
        let engine = JsonEngine::open(&dir, config()).unwrap();
        assert_eq!(engine.count("logs").unwrap(), 4);
        let loaded = engine.get("logs", "l0").unwrap().unwrap();
        assert_eq!(loaded.get("age").unwrap().as_i64(), Some(99));
        engine.close().unwrap();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn 集合列表摘要与版本() {
    let dir = temp_dir("meta");
    let engine = JsonEngine::open(&dir, config()).unwrap();
    engine.create_collection("knowledge").unwrap();
    engine.put("rules", "r1", doc("规则", 1)).unwrap();
    let names = engine.list_collections().unwrap();
    assert!(names.contains(&"knowledge".to_string()));
    assert!(names.contains(&"rules".to_string()));

    let version = engine.collection_version("rules").unwrap();
    assert!(version > 0);
    let digest = engine.collection_digest("rules").unwrap();
    assert_eq!(digest.len(), 32);
    engine.put("rules", "r1", doc("规则-改", 2)).unwrap();
    assert_ne!(digest, engine.collection_digest("rules").unwrap());

    let stats = engine.stats().unwrap();
    assert_eq!(stats.documents, 1);
    engine.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn 进程锁阻止重复打开() {
    let dir = temp_dir("lock");
    let engine = JsonEngine::open(&dir, config()).unwrap();
    let second = JsonEngine::open(&dir, config());
    assert!(matches!(second, Err(EngineError::Locked(_))));
    engine.close().unwrap();
    // 关闭后可再次打开。
    let reopened = JsonEngine::open(&dir, config()).unwrap();
    reopened.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn 关闭后拒绝访问() {
    let dir = temp_dir("closed");
    let engine = JsonEngine::open(&dir, config()).unwrap();
    engine.close().unwrap();
    assert!(matches!(
        engine.get("t", "a"),
        Err(EngineError::Closed(_))
    ));
    let _ = std::fs::remove_dir_all(&dir);
}
