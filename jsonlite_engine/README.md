# jsonlite_engine

`jsonlite-engine` 的 Python 套件說明。  
Python package documentation for `jsonlite-engine`.

---

## 繁體中文

### 這個套件是什麼

`jsonlite_engine` 同時包含：

1. **舊版 `JsonDatabase`**：每筆記錄一個 JSON 檔案，提供給既有程式與 `db_manager` 相容使用。
2. **新版 `JsonEngine`**：JSONB、WAL、MVCC、行鎖、索引、全文索引與 Service。
3. **`JsonEngineStore`**：讓舊業務層（論壇、圖書館）使用新引擎的相容層。
4. **論壇與圖書館業務層**：`ForumService`、`LibraryService`。
5. **CLI / Service / RemoteStore**：本地與遠端存取。

### 匯入方式

```python
from jsonlite_engine import JsonDatabase, JsonEngine, JsonEngineStore
from jsonlite_engine.forum_service import ForumService
from jsonlite_engine.library_demo import LibraryService
```

### 舊版 JSON 檔案資料庫

```python
from jsonlite_engine import JsonDatabase

db = JsonDatabase("database/legacy")
db.create_table("users", ["name", "email"], unique_columns=["email"])
user = db.insert("users", {"name": "張三", "email": "a@example.com"})
print(db.get("users", user["_id"]))
db.close()
```

適合小型檔案資料，但不是本專案的主要發展方向。

### 新版 JSONB 引擎

```python
from jsonlite_engine import JsonEngine

with JsonEngine("data/demo") as engine:
    engine.put("products", "p1", {"name": "範例", "price": 100})
    print(engine.get("products", "p1"))
```

功能包含：

- JSONB 文件格式
- WAL 與崩潰恢復
- MVCC 讀取快照
- 寫入衝突偵測
- 行鎖與死鎖偵測
- 程序獨佔鎖
- 索引持久化
- 自研分片全文索引
- Decimal / 日期 / UUID
- 聚合與受限數學表達式

### 相容層

`JsonEngineStore` 提供舊業務層需要的 `create_table`、`find`、`insert`、`update`、`delete`、`blob` 等介面，並負責舊 JSON 資料庫遷移。

### CLI 與 Service

```powershell
python -m jsonlite_engine.engine.cli --help
jdb serve database\forum --port 7000
```

### 更多文件

- [引擎使用說明](engine/README.md)
- [引擎設計文件](engine/DESIGN.md)
- [專案首頁](../README.md)

### 授權

Apache License 2.0。

---

## English

### What This Package Contains

`jsonlite_engine` includes:

1. **Legacy `JsonDatabase`**: one JSON file per record, kept for existing code and `db_manager`.
2. **`JsonEngine`**: JSONB, WAL, MVCC, row locks, indexes, full-text search, and service support.
3. **`JsonEngineStore`**: compatibility layer that lets the existing forum/library business layers use the new engine.
4. **Forum and library services**: `ForumService`, `LibraryService`.
5. **CLI / Service / RemoteStore**: local and remote access.

### Imports

```python
from jsonlite_engine import JsonDatabase, JsonEngine, JsonEngineStore
from jsonlite_engine.forum_service import ForumService
from jsonlite_engine.library_demo import LibraryService
```

### Legacy JSON File Database

```python
from jsonlite_engine import JsonDatabase

db = JsonDatabase("database/legacy")
db.create_table("users", ["name", "email"], unique_columns=["email"])
user = db.insert("users", {"name": "Alice", "email": "a@example.com"})
print(db.get("users", user["_id"]))
db.close()
```

Suitable for small file-based datasets, but not the primary direction of this project.

### New JSONB Engine

```python
from jsonlite_engine import JsonEngine

with JsonEngine("data/demo") as engine:
    engine.put("products", "p1", {"name": "Example", "price": 100})
    print(engine.get("products", "p1"))
```

Features:

- JSONB document format
- WAL and crash recovery
- MVCC read snapshots
- Write-conflict detection
- Row locks and deadlock detection
- Process-wide exclusive lock
- Persisted indexes
- Custom sharded full-text index
- Decimal / date / UUID types
- Aggregation and restricted math expressions

### Compatibility Layer

`JsonEngineStore` provides the legacy-facing API needed by the business layers, including `create_table`, `find`, `insert`, `update`, `delete`, blobs, and legacy JSON migration.

### CLI and Service

```powershell
python -m jsonlite_engine.engine.cli --help
jdb serve database\forum --port 7000
```

### More Documentation

- [Engine guide](engine/README.md)
- [Engine design](engine/DESIGN.md)
- [Project README](../README.md)

### License

Apache License 2.0.
