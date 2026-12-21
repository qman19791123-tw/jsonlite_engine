//! 轻量基准测试，与 Python 版 `engine/bench.py` 对齐，并额外测存储层查询。
//!
//! 运行：
//!   cargo run --release --bin bench -- --count 10000
//!   cargo run --release --bin bench -- --count 10000 --store

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use jsonlite_engine_rs::store::StoreOptions;
use jsonlite_engine_rs::{EngineConfig, JsonEngine, JsonEngineStore, Value};

fn human_size(size: u64) -> String {
    let mut value = size as f64;
    for unit in ["B", "KB", "MB", "GB"] {
        if value < 1024.0 || unit == "GB" {
            return format!("{value:.1} {unit}");
        }
        value /= 1024.0;
    }
    format!("{value:.1} GB")
}

fn dir_stats(root: &Path) -> (usize, u64) {
    let mut files = 0usize;
    let mut size = 0u64;
    if let Ok(entries) = fs::read_dir(root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                let (sub_files, sub_size) = dir_stats(&path);
                files += sub_files;
                size += sub_size;
            } else if let Ok(metadata) = entry.metadata() {
                files += 1;
                size += metadata.len();
            }
        }
    }
    (files, size)
}

fn product(index: usize) -> Value {
    Value::Object(vec![
        ("name".to_string(), Value::Str(format!("商品 {index}"))),
        ("price".to_string(), Value::Int((index % 10_000) as i128)),
        ("stock".to_string(), Value::Int((index % 100) as i128)),
        (
            "tags".to_string(),
            Value::Array(vec![
                Value::Str("a".to_string()),
                Value::Str("b".to_string()),
                Value::Str("c".to_string()),
            ]),
        ),
        ("description".to_string(), Value::Str("描述".repeat(100))),
    ])
}

fn temp_root() -> PathBuf {
    std::env::temp_dir().join(format!(
        "jsonlite-rs-bench-{}",
        uuid::Uuid::new_v4().simple()
    ))
}

fn main() {
    let mut count = 10_000usize;
    let mut sync_writes = false;
    let mut keep = false;
    let mut store_mode = false;
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut index = 0usize;
    while index < args.len() {
        match args[index].as_str() {
            "--count" => {
                count = args
                    .get(index + 1)
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(count);
                index += 2;
            }
            "--sync" => {
                sync_writes = true;
                index += 1;
            }
            "--keep" => {
                keep = true;
                index += 1;
            }
            "--store" => {
                store_mode = true;
                index += 1;
            }
            _ => index += 1,
        }
    }
    let root = temp_root();
    fs::create_dir_all(&root).unwrap();

    let config = EngineConfig {
        cache_bytes: 8 * 1024 * 1024,
        memtable_bytes: 8 * 1024 * 1024,
        sync_writes,
        compact_segments: 8,
        ..EngineConfig::default()
    };

    // 写入
    let started = Instant::now();
    let engine = JsonEngine::open(&root, config.clone()).expect("打开引擎");
    for item in 0..count {
        engine
            .put("products", &format!("p{item}"), product(item))
            .expect("写入");
    }
    engine.flush().expect("刷盘");
    engine.close().expect("关闭");
    let write_time = started.elapsed();
    let (files, size) = dir_stats(&root);
    println!(
        "write {count}: {:.2}s ({:.0} ops/s), files={files}, disk={}",
        write_time.as_secs_f64(),
        count as f64 / write_time.as_secs_f64(),
        human_size(size)
    );

    // 重开
    let started = Instant::now();
    let engine = JsonEngine::open(&root, config.clone()).expect("重新打开");
    println!("open: {:.3}s", started.elapsed().as_secs_f64());

    // 随机点查 100 次
    let step = (count / 100).max(1);
    let started = Instant::now();
    let mut hits = 0usize;
    for item in (0..count).step_by(step) {
        if engine.get("products", &format!("p{item}")).unwrap().is_some() {
            hits += 1;
        }
    }
    let get_time = started.elapsed();
    println!(
        "get 100: {:.1}ms (hits={hits}, {:.0} ops/s)",
        get_time.as_secs_f64() * 1000.0,
        hits as f64 / get_time.as_secs_f64()
    );

    // 顺序扫描
    let started = Instant::now();
    let page = engine
        .scan("products", 50, (count / 2).min(5000))
        .expect("扫描");
    println!(
        "scan 50: {:.1}ms, got={}",
        started.elapsed().as_secs_f64() * 1000.0,
        page.len()
    );
    engine.close().expect("关闭");

    if store_mode {
        let root = temp_root();
        let options = StoreOptions {
            blob_threshold: 0,
            cache_bytes: 8 * 1024 * 1024,
            memtable_bytes: 8 * 1024 * 1024,
            sync_writes: false,
            compact_segments: 8,
            ..StoreOptions::default()
        };
        let store = JsonEngineStore::open(&root, options).expect("打开存储层");
        let columns: Vec<String> = ["name", "price", "stock", "tags", "description"]
            .iter()
            .map(|item| item.to_string())
            .collect();
        store.create_table("products", &columns, &[]).unwrap();
        store.set_index_plan("products", &["price".to_string()]);
        store.set_order_plan("products", &["price".to_string()]);

        let started = Instant::now();
        for item in 0..count {
            store.insert("products", product(item)).expect("插入");
        }
        let insert_time = started.elapsed();
        println!(
            "store insert {count}: {:.2}s ({:.0} ops/s)",
            insert_time.as_secs_f64(),
            count as f64 / insert_time.as_secs_f64()
        );

        let query = Value::Object(vec![(
            "price".to_string(),
            Value::Object(vec![("$gte".to_string(), Value::Int(5000))]),
        )]);
        let started = Instant::now();
        let rows = store
            .find("products", Some(&query), Some("price"), true, Some(50), 0, false)
            .expect("查询");
        println!(
            "store find 50: {:.2}ms, got={}",
            started.elapsed().as_secs_f64() * 1000.0,
            rows.len()
        );
        let started = Instant::now();
        let total = store.count("products", Some(&query)).expect("计数");
        println!(
            "store count: {:.2}ms, matched={total}",
            started.elapsed().as_secs_f64() * 1000.0
        );
        let started = Instant::now();
        let sum = store
            .aggregate("products", "price", "sum", Some(&query))
            .expect("聚合");
        println!(
            "store aggregate sum: {:.2}ms, value={sum}",
            started.elapsed().as_secs_f64() * 1000.0
        );
        store.close().expect("关闭存储层");
        if !keep {
            let _ = fs::remove_dir_all(&root);
        }
    }

    if keep {
        println!("kept: {}", root.display());
    } else {
        let _ = fs::remove_dir_all(&root);
    }
}
