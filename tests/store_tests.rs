//! 存储层（`store.rs`）集成测试：表结构、唯一约束、查询、聚合、blob、
//! 索引快照持久化与全文检索。

use std::fs;
use std::path::PathBuf;

use jsonlite_engine_rs::{JsonEngineStore, StoreOptions, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "jdb-store-{tag}-{}",
        uuid::Uuid::new_v4().simple()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn store_at(dir: &PathBuf, blob_threshold: i64) -> JsonEngineStore {
    let options = StoreOptions {
        blob_threshold,
        ..StoreOptions::default()
    };
    JsonEngineStore::open(dir, options).expect("打开存储层")
}

fn obj(items: Vec<(&str, Value)>) -> Value {
    Value::Object(items.into_iter().map(|(key, value)| (key.to_string(), value)).collect())
}

fn columns(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| item.to_string()).collect()
}

fn op(name: &str, value: Value) -> Value {
    Value::Object(vec![(name.to_string(), value)])
}

fn text(value: &str) -> Value {
    Value::Str(value.to_string())
}

#[test]
fn 表结构与唯一约束() {
    let dir = temp_dir("schema");
    let store = store_at(&dir, 0);
    let table = "posts";
    store
        .create_table(table, &columns(&["title", "score"]), &columns(&["title"]))
        .unwrap();

    store
        .insert(
            table,
            obj(vec![("title", text("第一篇")), ("score", Value::Int(10))]),
        )
        .unwrap();
    let duplicate = store.insert(table, obj(vec![("title", text("第一篇"))]));
    assert!(duplicate.is_err(), "唯一字段重复应报错");

    let info = store.read_table(table).unwrap();
    assert_eq!(info.get("count").and_then(|value| value.as_i128()), Some(1));
    assert_eq!(
        store.column_names(table).unwrap(),
        columns(&["title", "score"])
    );

    store.add_column(table, "tag").unwrap();
    assert_eq!(
        store.column_names(table).unwrap(),
        columns(&["title", "score", "tag"])
    );
    assert!(store
        .insert(table, obj(vec![("unknown", Value::Int(1))]))
        .is_err());

    let index = store.create_index(table, "score", true).unwrap();
    assert_eq!(index.get("type").and_then(|value| value.as_str()), Some("hash+order"));
    let listed = store.list_indexes(table).unwrap();
    assert_eq!(
        listed
            .get("hash")
            .and_then(|value| value.get("score"))
            .and_then(|value| value.as_i128()),
        Some(1)
    );

    store.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn 查询操作符与分页() {
    let dir = temp_dir("query");
    let store = store_at(&dir, 0);
    let table = "resumes";
    store
        .create_table(table, &columns(&["name", "score", "city"]), &[])
        .unwrap();
    for (index, city) in ["台北", "高雄", "台北", "台中"].iter().enumerate() {
        store
            .insert(
                table,
                obj(vec![
                    ("name", text(&format!("候选人{index}"))),
                    ("score", Value::Int((index as i128 + 1) * 10)),
                    ("city", text(city)),
                ]),
            )
            .unwrap();
    }

    let query = obj(vec![("score", op("$gt", Value::Int(10)))]);
    let rows = store
        .find(table, Some(&query), Some("score"), true, None, 0, false)
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get("score").and_then(|value| value.as_i128()), Some(40));

    let page = store
        .find(table, None, Some("score"), false, Some(2), 1, false)
        .unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].get("score").and_then(|value| value.as_i128()), Some(20));

    let city_query = obj(vec![("city", text("台北"))]);
    assert_eq!(store.count(table, Some(&city_query)).unwrap(), 2);
    let in_query = obj(vec![(
        "city",
        op("$in", Value::Array(vec![text("台北"), text("台中")])),
    )]);
    assert_eq!(store.count(table, Some(&in_query)).unwrap(), 3);
    // $has 是通用数组成员匹配：数组字段按元素精确匹配，标量字段不参与
    store
        .insert(
            table,
            obj(vec![
                ("name", text("多城市候选人")),
                ("score", Value::Int(50)),
                ("city", Value::Array(vec![text("台北"), text("台中")])),
            ]),
        )
        .unwrap();
    let has_query = obj(vec![("city", op("$has", text("台北")))]);
    assert_eq!(store.count(table, Some(&has_query)).unwrap(), 1);
    let has_any_query = obj(vec![(
        "city",
        op("$has", Value::Array(vec![text("台中"), text("高雄")])),
    )]);
    assert_eq!(store.count(table, Some(&has_any_query)).unwrap(), 1);
    assert_eq!(
        store
            .count(table, Some(&obj(vec![("city", op("$has", text("台")))])))
            .unwrap(),
        0
    );
    // 純量 "台北" 不能被 $has 當成陣列匹配
    assert_eq!(store.count(table, Some(&has_query)).unwrap(), 1);
    store.delete(table, "5").unwrap();
    let range = obj(vec![(
        "score",
        Value::Object(vec![
            ("$gte".to_string(), Value::Int(20)),
            ("$lte".to_string(), Value::Int(30)),
        ]),
    )]);
    assert_eq!(store.count(table, Some(&range)).unwrap(), 2);
    assert!(store
        .find(table, Some(&obj(vec![("missing", Value::Int(1))])), None, false, None, 0, false)
        .is_err());

    let one = store
        .find_one(table, Some(&query), Some("score"), false, false)
        .unwrap()
        .expect("应命中一条");
    assert_eq!(one.get("score").and_then(|value| value.as_i128()), Some(20));

    store.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn 聚合与分组() {
    let dir = temp_dir("aggregate");
    let store = store_at(&dir, 0);
    let table = "orders";
    store
        .create_table(table, &columns(&["city", "amount"]), &[])
        .unwrap();
    for (city, amount) in [("台北", 100), ("台北", 50), ("高雄", 30)] {
        store
            .insert(
                table,
                obj(vec![("city", text(city)), ("amount", Value::Int(amount))]),
            )
            .unwrap();
    }

    let sum = store.aggregate(table, "amount", "sum", None).unwrap();
    assert_eq!(sum.as_i128(), Some(180));
    let avg = store.aggregate(table, "amount", "avg", None).unwrap();
    assert_eq!(avg.as_f64(), Some(60.0));
    let max = store.aggregate(table, "amount", "max", None).unwrap();
    assert_eq!(max.as_i128(), Some(100));
    let count = store.aggregate(table, "amount", "count", None).unwrap();
    assert_eq!(count.as_i128(), Some(3));

    let groups = store
        .group_aggregate(table, "city", "amount", "sum", None)
        .unwrap();
    assert_eq!(
        groups.get("台北").and_then(|value| value.as_i128()),
        Some(150)
    );
    assert_eq!(
        groups.get("高雄").and_then(|value| value.as_i128()),
        Some(30)
    );

    store.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn 更新删除与批量删除() {
    let dir = temp_dir("mutate");
    let store = store_at(&dir, 0);
    let table = "jobs";
    store
        .create_table(table, &columns(&["title", "status"]), &[])
        .unwrap();
    let first = store
        .insert(
            table,
            obj(vec![("title", text("岗位A")), ("status", text("open"))]),
        )
        .unwrap();
    let first_id = first.get("_id").and_then(|value| value.as_str()).unwrap().to_string();
    let second = store
        .insert(
            table,
            obj(vec![("title", text("岗位B")), ("status", text("open"))]),
        )
        .unwrap();
    let second_id = second.get("_id").and_then(|value| value.as_str()).unwrap().to_string();

    let updated = store
        .update(table, &first_id, obj(vec![("status", text("closed"))]))
        .unwrap()
        .expect("更新应命中");
    assert_eq!(updated.get("status").and_then(|value| value.as_str()), Some("closed"));
    assert_eq!(updated.get("title").and_then(|value| value.as_str()), Some("岗位A"));

    let closed = obj(vec![("status", text("closed"))]);
    assert_eq!(store.count(table, Some(&closed)).unwrap(), 1);

    assert!(store.delete(table, &second_id).unwrap());
    assert!(!store.delete(table, &second_id).unwrap());

    store
        .insert(
            table,
            obj(vec![("title", text("岗位C")), ("status", text("closed"))]),
        )
        .unwrap();
    let removed = store.delete_many(table, Some(&closed)).unwrap();
    assert_eq!(removed, 2);
    assert_eq!(store.table_size(table).unwrap(), 0);

    store.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn blob外置与解析() {
    let dir = temp_dir("blob");
    let store = store_at(&dir, 8);
    let table = "posts";
    store
        .create_table(table, &columns(&["title", "content"]), &[])
        .unwrap();
    let long_text = "这是一段足够长的正文内容，用来触发 blob 外置。".repeat(4);
    let inserted = store
        .insert(
            table,
            obj(vec![("title", text("标题")), ("content", text(&long_text))]),
        )
        .unwrap();
    let doc_id = inserted.get("_id").and_then(|value| value.as_str()).unwrap().to_string();
    let stored = inserted.get("content").unwrap();
    assert!(
        stored.get("$blob").and_then(|value| value.as_str()).is_some(),
        "长正文应外置为 $blob"
    );

    let resolved = store.get(table, &doc_id, true).unwrap().unwrap();
    assert_eq!(
        resolved.get("content").and_then(|value| value.as_str()),
        Some(long_text.as_str())
    );

    let blob_value = store.read_blob(table, &doc_id, "content").unwrap().unwrap();
    assert_eq!(blob_value.as_str(), Some(long_text.as_str()));

    let stats = store.blob_stats(table).unwrap();
    assert_eq!(stats.get("count").and_then(|value| value.as_i128()), Some(1));

    store.delete(table, &doc_id).unwrap();
    assert_eq!(store.gc_blobs(Some(table)).unwrap(), 1);

    store.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn 索引快照与重开() {
    let dir = temp_dir("snapshot");
    let store = store_at(&dir, 0);
    let table = "knowledge";
    store
        .create_table(table, &columns(&["title", "score"]), &[])
        .unwrap();
    store.set_index_plan(table, &columns(&["score"]));
    for index in 0..20 {
        store
            .insert(
                table,
                obj(vec![
                    ("title", text(&format!("条目{index}"))),
                    ("score", Value::Int(index)),
                ]),
            )
            .unwrap();
    }
    let query = obj(vec![("score", op("$gte", Value::Int(10)))]);
    assert_eq!(store.count(table, Some(&query)).unwrap(), 10);
    assert!(dir.join("indexes").join(format!("{table}.idx.gz")).is_file());
    store.close().unwrap();

    let reopened = store_at(&dir, 0);
    let rows = reopened
        .find(table, Some(&query), Some("score"), false, Some(3), 0, false)
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get("score").and_then(|value| value.as_i128()), Some(10));
    let snapshot_bytes = fs::read(dir.join("indexes").join(format!("{table}.idx.gz"))).unwrap();
    assert!(!snapshot_bytes.is_empty());

    reopened.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn 全文检索() {
    let dir = temp_dir("text");
    let store = store_at(&dir, 40);
    let table = "knowledge";
    store
        .create_table(table, &columns(&["title", "content"]), &[])
        .unwrap();
    store.set_text_plan(table, &columns(&["title", "content"]));
    let long_content = "量子計算與量子糾纏是重要的研究方向。".repeat(12);
    store
        .insert(
            table,
            obj(vec![("title", text("量子筆記")), ("content", text(&long_content))]),
        )
        .unwrap();
    store
        .insert(
            table,
            obj(vec![
                ("title", text("古典力學")),
                ("content", text("牛頓運動定律與萬有引力。")),
            ]),
        )
        .unwrap();

    let (total, rows) = store
        .search_text(
            table,
            "量子",
            &columns(&["title", "content"]),
            None,
            None,
            false,
            None,
            0,
            false,
        )
        .unwrap();
    assert_eq!(total, 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("title").and_then(|value| value.as_str()), Some("量子筆記"));

    let (total, _) = store
        .search_text(
            table,
            "牛頓",
            &columns(&["title", "content"]),
            None,
            None,
            false,
            None,
            0,
            false,
        )
        .unwrap();
    assert_eq!(total, 1);

    assert!(!dir.join("indexes").join("fts_rust").exists());
    store.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn 旧版全文索引目录会被清理() {
    let dir = temp_dir("fts-cleanup");
    let legacy = dir.join("indexes").join("fts_rust").join("jobs");
    fs::create_dir_all(&legacy).unwrap();
    fs::write(legacy.join("manifest.json"), "{}").unwrap();
    fs::write(legacy.join("delta.jsonl"), "{}\n").unwrap();

    let store = store_at(&dir, 0);
    store.close().unwrap();
    assert!(!dir.join("indexes").join("fts_rust").exists());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn 删除表与重开空库() {
    let dir = temp_dir("drop");
    let store = store_at(&dir, 0);
    let table = "temp_table";
    store
        .create_table(table, &columns(&["name"]), &[])
        .unwrap();
    store.insert(table, obj(vec![("name", text("a"))])).unwrap();
    assert!(store.drop_table(table).unwrap());
    assert!(!store.drop_table(table).unwrap());
    assert!(store.list_tables().is_empty());
    store.close().unwrap();

    let reopened = store_at(&dir, 0);
    assert!(reopened.list_tables().is_empty());
    assert!(!reopened.has_table(table));
    reopened.close().unwrap();
    let _ = fs::remove_dir_all(&dir);
}
