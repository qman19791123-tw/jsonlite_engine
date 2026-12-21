//! Tantivy 嵌入式全文索引（MIT 授權）。
//!
//! 作為 jsonlite 的派生索引：主資料仍是 JSON 文檔，索引僅保存
//! 展平後的檢索詞（CJK/ASCII bigram）與正規化原文用於精確校驗，
//! 可隨時由主資料全量重建。

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use tantivy::collector::TopDocs;
use tantivy::query::{BooleanQuery, Occur, TermQuery};
use tantivy::schema::{
    Field, IndexRecordOption, Schema, TextFieldIndexing, TextOptions, Value as TantivyValue, STRING,
};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument, Term};

use crate::errors::EngineError;
use crate::value::Value;

const INDEX_DIR: &str = "tantivy";
const INDEX_VERSION: &str = "4";
const WRITER_BUDGET_BYTES: usize = 30 * 1024 * 1024;
const MAX_SEARCH_HITS: usize = 20_000;

struct SearchInner {
    writer: IndexWriter,
    reader: IndexReader,
    table_field: Field,
    key_field: Field,
    id_field: Field,
    tokens_field: Field,
    raw_field: Field,
}

pub struct SearchIndex {
    inner: Mutex<Option<SearchInner>>,
    pending: AtomicUsize,
}

fn build_schema() -> Schema {
    let mut builder = Schema::builder();
    builder.add_text_field("table", STRING);
    builder.add_text_field("key", STRING);
    let stored_id = TextOptions::default()
        .set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer("raw")
                .set_index_option(IndexRecordOption::Basic),
        )
        .set_stored();
    builder.add_text_field("id", stored_id);
    let tokens = TextOptions::default().set_indexing_options(
        TextFieldIndexing::default()
            .set_tokenizer("raw")
            .set_index_option(IndexRecordOption::WithFreqs),
    );
    builder.add_text_field("tokens", tokens);
    builder.add_text_field("raw", TextOptions::default().set_stored());
    builder.build()
}

impl SearchIndex {
    pub fn open(root: &Path) -> Result<SearchIndex, EngineError> {
        let dir: PathBuf = root.join(INDEX_DIR);
        let schema = build_schema();
        let version_path = dir.join("jsonlite_index_version");
        let version_ok = fs::read_to_string(&version_path)
            .map(|value| value.trim() == INDEX_VERSION)
            .unwrap_or(false);
        let existing = if version_ok {
            open_valid_index(&dir, &schema)
        } else {
            Err(EngineError::Validation("索引版本需重建".into()))
        };
        let index = match existing {
            Ok(index) => index,
            Err(_) => {
                if dir.exists() {
                    let _ = fs::remove_dir_all(&dir);
                }
                fs::create_dir_all(&dir)?;
                let created = Index::create_in_dir(&dir, schema.clone())
                    .map_err(|error| EngineError::Internal(format!("建立 Tantivy 索引失败：{error}")))?;
                let _ = fs::write(&version_path, INDEX_VERSION);
                created
            }
        };
        let schema = index.schema();
        let field = |name: &str| -> Field {
            schema
                .get_field(name)
                .unwrap_or_else(|_| panic!("Tantivy schema 缺少字段：{name}"))
        };
        let writer = index
            .writer(WRITER_BUDGET_BYTES)
            .map_err(|error| EngineError::Internal(format!("打开 Tantivy IndexWriter 失败：{error}")))?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .map_err(|error| EngineError::Internal(format!("打开 Tantivy IndexReader 失败：{error}")))?;
        Ok(SearchIndex {
            inner: Mutex::new(Some(SearchInner {
                writer,
                reader,
                table_field: field("table"),
                key_field: field("key"),
                id_field: field("id"),
                tokens_field: field("tokens"),
                raw_field: field("raw"),
            })),
            pending: AtomicUsize::new(0),
        })
    }

    /// 關閉索引並釋放 Tantivy 目錄鎖（供同進程重新開啟）。
    pub fn close(&self) {
        let _ = self.commit_if_pending();
        let mut guard = self.inner.lock();
        if let Some(inner) = guard.take() {
            drop(inner);
        }
    }

    fn closed_error() -> EngineError {
        EngineError::Closed("Tantivy 索引已關閉".into())
    }

    pub fn upsert(
        &self,
        table: &str,
        id: &str,
        document: &Value,
        columns: Option<&[String]>,
    ) -> Result<(), EngineError> {
        let (raw, tokens) = build_document_text(document, columns);
        let guard = self.inner.lock();
        let inner = guard.as_ref().ok_or_else(Self::closed_error)?;
        let key = format!("{table}\u{1f}{id}");
        inner
            .writer
            .delete_term(Term::from_field_text(inner.key_field, &key));
        let mut doc = TantivyDocument::new();
        doc.add_text(inner.table_field, table);
        doc.add_text(inner.key_field, &key);
        doc.add_text(inner.id_field, id);
        doc.add_text(inner.raw_field, &raw);
        for token in &tokens {
            doc.add_text(inner.tokens_field, token);
        }
        inner
            .writer
            .add_document(doc)
            .map_err(|error| EngineError::Internal(format!("Tantivy 寫入失敗：{error}")))?;
        drop(guard);
        self.pending.fetch_add(1, Ordering::Release);
        Ok(())
    }

    pub fn delete(&self, table: &str, id: &str) -> Result<(), EngineError> {
        let guard = self.inner.lock();
        let inner = guard.as_ref().ok_or_else(Self::closed_error)?;
        let key = format!("{table}\u{1f}{id}");
        inner
            .writer
            .delete_term(Term::from_field_text(inner.key_field, &key));
        drop(guard);
        self.pending.fetch_add(1, Ordering::Release);
        Ok(())
    }

    pub fn clear(&self) -> Result<(), EngineError> {
        let guard = self.inner.lock();
        let inner = guard.as_ref().ok_or_else(Self::closed_error)?;
        inner
            .writer
            .delete_all_documents()
            .map_err(|error| EngineError::Internal(format!("Tantivy 清空索引失敗：{error}")))?;
        drop(guard);
        self.pending.fetch_add(1, Ordering::Release);
        Ok(())
    }

    pub fn commit_if_pending(&self) -> Result<(), EngineError> {
        if self.pending.swap(0, Ordering::AcqRel) == 0 {
            return Ok(());
        }
        let mut guard = self.inner.lock();
        let Some(inner) = guard.as_mut() else {
            return Ok(());
        };
        if let Err(error) = inner.writer.commit() {
            self.pending.fetch_add(1, Ordering::Release);
            return Err(EngineError::Internal(format!("Tantivy 提交失敗：{error}")));
        }
        if let Err(error) = inner.reader.reload() {
            return Err(EngineError::Internal(format!("Tantivy reader 重載失敗：{error}")));
        }
        Ok(())
    }

    pub fn doc_count(&self) -> Result<u64, EngineError> {
        self.commit_if_pending()?;
        let guard = self.inner.lock();
        let Some(inner) = guard.as_ref() else {
            return Ok(0);
        };
        Ok(inner.reader.searcher().num_docs())
    }

    /// 全文檢索：回傳 `None` 表示查詢過短/不適用，交回舊文字索引或上層降級。
    pub fn search(
        &self,
        table: &str,
        keyword: &str,
        limit: usize,
    ) -> Result<Option<Vec<(String, f32)>>, EngineError> {
        let terms: Vec<String> = keyword
            .split_whitespace()
            .map(|term| term.trim().to_lowercase())
            .filter(|term| !term.is_empty())
            .collect();
        if terms.is_empty() {
            return Ok(None);
        }
        let mut token_set: HashSet<String> = HashSet::new();
        for term in &terms {
            let normalized = normalize_for_tokens(term);
            if normalized.chars().count() < 2 {
                return Ok(None);
            }
            for token in bigrams(&normalized) {
                token_set.insert(token);
            }
        }
        if token_set.is_empty() {
            return Ok(None);
        }
        self.commit_if_pending()?;
        let guard = self.inner.lock();
        let inner = guard.as_ref().ok_or_else(Self::closed_error)?;
        let searcher = inner.reader.searcher();
        let mut clauses: Vec<(Occur, Box<dyn tantivy::query::Query>)> = Vec::new();
        clauses.push((
            Occur::Must,
            Box::new(TermQuery::new(
                Term::from_field_text(inner.table_field, table),
                IndexRecordOption::Basic,
            )),
        ));
        let mut tokens: Vec<String> = token_set.into_iter().collect();
        tokens.sort();
        for token in &tokens {
            clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(inner.tokens_field, token),
                    IndexRecordOption::Basic,
                )),
            ));
        }
        let query = BooleanQuery::new(clauses);
        let fetch_limit = limit.clamp(1, MAX_SEARCH_HITS);
        let top = searcher
            .search(&query, &TopDocs::with_limit(fetch_limit).order_by_score())
            .map_err(|error| EngineError::Internal(format!("Tantivy 查詢失敗：{error}")))?;
        let mut hits: Vec<(String, f32)> = Vec::new();
        for (score, address) in top {
            let doc: TantivyDocument = searcher
                .doc(address)
                .map_err(|error| EngineError::Internal(format!("Tantivy 讀取文檔失敗：{error}")))?;
            let id = doc
                .get_first(inner.id_field)
                .and_then(|value| value.as_str().map(str::to_string));
            let raw = doc
                .get_first(inner.raw_field)
                .and_then(|value| value.as_str().map(str::to_string));
            let (Some(id), Some(raw)) = (id, raw) else {
                continue;
            };
            let raw_lower = raw.to_lowercase();
            // bigram 只做候選召回，再用原文子串校驗避免誤召回，保持與既有子串搜尋語義一致
            if terms.iter().all(|term| raw_lower.contains(term)) {
                hits.push((id, score));
            }
        }
        Ok(Some(hits))
    }
}

fn open_valid_index(dir: &Path, schema: &Schema) -> Result<Index, EngineError> {
    if !dir.exists() {
        return Err(EngineError::Validation("索引不存在".into()));
    }
    let index = Index::open_in_dir(dir)
        .map_err(|error| EngineError::Internal(format!("開啟 Tantivy 索引失敗：{error}")))?;
    let existing = index.schema();
    for name in ["table", "key", "id", "tokens", "raw"] {
        let ok = existing.get_field(name).is_ok() && schema.get_field(name).is_ok();
        if !ok {
            return Err(EngineError::Validation("Tantivy schema 不相容".into()));
        }
    }
    Ok(index)
}

fn normalize_for_tokens(text: &str) -> String {
    text.chars()
        .flat_map(char::to_lowercase)
        .filter(|c| c.is_alphanumeric() || "+#._-/&".contains(*c))
        .collect()
}

fn bigrams(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() < 2 {
        return Vec::new();
    }
    chars
        .windows(2)
        .map(|pair| pair.iter().collect::<String>())
        .collect()
}

fn collect_strings(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::Str(text)
        | Value::Decimal(text)
        | Value::DateTime(text)
        | Value::Date(text)
        | Value::Uuid(text) => {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                out.push(trimmed.to_string());
            }
        }
        Value::Int(number) => out.push(number.to_string()),
        Value::Float(number) => out.push(number.to_string()),
        Value::Bool(flag) => out.push(flag.to_string()),
        Value::Array(items) => {
            for item in items {
                collect_strings(item, out);
            }
        }
        Value::Object(pairs) => {
            for (_, item) in pairs {
                collect_strings(item, out);
            }
        }
        Value::Null => {}
    }
}

/// 依 schema 的 text 計畫決定要索引哪些欄位；未配置時通用地索引所有非系統欄位。
/// 引擎內不包含任何業務表名或欄位名。
fn build_document_text(document: &Value, columns: Option<&[String]>) -> (String, Vec<String>) {
    let mut pieces: Vec<String> = Vec::new();
    if let Some(columns) = columns {
        for column in columns {
            if let Some(value) = document.get(column) {
                collect_strings(value, &mut pieces);
            }
        }
    } else if let Some(pairs) = document.as_object() {
        for (column, value) in pairs {
            if column.starts_with('_') {
                continue;
            }
            collect_strings(value, &mut pieces);
        }
    }
    let raw = pieces.join("\n");
    let mut token_set: HashSet<String> = HashSet::new();
    for piece in &pieces {
        for part in piece.split_whitespace() {
            let normalized = normalize_for_tokens(part);
            if normalized.chars().count() < 2 {
                continue;
            }
            for token in bigrams(&normalized) {
                token_set.insert(token);
            }
        }
        // 中文常無空白分隔，整段也建立 bigram 詞元
        let compact: String = piece.chars().filter(|c| !c.is_whitespace()).collect();
        let normalized = normalize_for_tokens(&compact);
        if normalized.chars().count() >= 2 {
            for token in bigrams(&normalized) {
                token_set.insert(token);
            }
        }
    }
    let mut tokens: Vec<String> = token_set.into_iter().collect();
    tokens.sort();
    (raw, tokens)
}
