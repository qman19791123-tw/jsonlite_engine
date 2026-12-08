# JSONLite Engine

JSONB + WAL 嵌入式文件資料庫。  
Embedded document database with JSONB storage, WAL, MVCC snapshots, row locks, indexes, full-text search, and an optional TCP service.

---

## 繁體中文

### 快速開始

```python
from jsonlite_engine import JsonEngine

engine = JsonEngine(
    "data/products",
    cache_bytes=64 * 1024 * 1024,
    memtable_bytes=8 * 1024 * 1024,
    sync_writes=True,
    compact_segments=8,
)

engine.create_collection("products")
engine.put("products", "p1", {
    "name": "範例商品",
    "price": 1999,
    "tags": ["新品", "免運"],
})

print(engine.get("products", "p1"))

with engine.transaction() as tx:
    tx.put("products", "p2", {"name": "商品二", "price": 2999})
    tx.delete("products", "p1")

engine.flush()
engine.close()
```

### API

| 方法 | 說明 |
|---|---|
| `put(collection, doc_id, document)` | 單文件自動提交 |
| `get(collection, doc_id)` | 依 ID 讀取，回傳副本 |
| `delete(collection, doc_id)` | 刪除文件 |
| `exists(collection, doc_id)` | 判斷文件是否存在 |
| `scan(collection, limit=100, offset=0)` | 順序掃描 |
| `count(collection)` | 文件數 |
| `create_collection(name)` | 註冊集合 |
| `list_collections()` | 集合列表 |
| `transaction()` | 多文件事務 |
| `snapshot()` | 唯讀 MVCC 快照 |
| `flush()` | MemTable 寫入 Segment |
| `compact()` | 合併 Segment |
| `sync()` | fsync WAL |
| `stats()` | 執行狀態 |

### MVCC 與交易

- 交易開始時固定 `snapshot_seq`
- 讀取自己的未提交寫入
- 提交時偵測寫寫衝突
- 衝突拋出 `TransactionConflictError`
- 需要讀後寫保護時使用 `tx.lock_row()`
- 行鎖支援等待逾時與簡單死鎖偵測
- 有活動快照時禁止 compaction
- 快照全部關閉後會裁剪舊版本

```python
with engine.transaction() as tx:
    tx.lock_row("products", "p1", timeout=2.0)
    doc = tx.get("products", "p1")
    tx.put("products", "p1", {**doc, "stock": doc["stock"] - 1})
```

### 擴充型別

JSONB 支援：

- `Decimal`
- `datetime.date`
- `datetime.datetime`
- `uuid.UUID`

`JsonEngineStore.aggregate()` 支援 `count / sum / avg / min / max`；金額使用 Decimal 計算，不先轉 float。

`jsonlite_engine.engine.expression.evaluate()` 支援受限數學表達式，例如：

```python
from jsonlite_engine.engine.expression import evaluate
evaluate("price * quantity + tax", {
    "price": 19.9,
    "quantity": 3,
    "tax": 1.3,
})
```

### 索引與全文搜尋

- 二級索引快照：`indexes/*.pkl.gz`
- 索引版本以集合摘要判斷
- 啟動載入快照，過期時背景重建
- 全文索引：`indexes/fts/<table>/`
  - 字元 bigram 倒排
  - 分片儲存
  - `delta.bin` 增量更新
  - 不依賴 SQLite

### Service

```powershell
python -m jsonlite_engine.engine.cli serve database\forum --port 7000
```

- 單寫入佇列
- 多讀取執行緒
- 有界佇列背壓
- 每 IP 權杖桶限流
- 錯誤碼 `busy` / `rate_limited`
- 優雅關閉

跨機器存取時，Service 需監聽所有網卡：

```powershell
python -m jsonlite_engine.engine.cli serve database\forum --host 0.0.0.0 --port 7000
```

> Service 沒有鑑權與 TLS，`0.0.0.0` 會讓同網段機器直接連入；僅建議受信任內網使用。

### CLI

```powershell
python -m jsonlite_engine.engine.cli stats --root database\forum
python -m jsonlite_engine.engine.cli get --root database\forum posts <id>
python -m jsonlite_engine.engine.cli find --root database\forum posts --limit 20
python -m jsonlite_engine.engine.cli aggregate --root database\forum orders amount --agg sum
python -m jsonlite_engine.engine.cli group --root database\forum orders status amount --agg sum
python -m jsonlite_engine.engine.cli expr "price * quantity + tax" --file doc.json
python -m jsonlite_engine.engine.cli export --root database\forum posts --file posts.json
python -m jsonlite_engine.engine.cli import --root database\forum posts --file posts.json
python -m jsonlite_engine.engine.cli backup database\forum --to backup-dir
python -m jsonlite_engine.engine.cli restore backup-dir --to restored-dir
python -m jsonlite_engine.engine.cli fsck database\forum
python -m jsonlite_engine.engine.cli repair database\forum
```

遠端模式：

```powershell
python -m jsonlite_engine.engine.cli get --remote 127.0.0.1:7000 posts <id>
```

### 維護與安全

- 同一資料目錄只允許一個程序開啟
- 啟動時驗證 manifest、Segment footer、WAL
- `fsck` 檢查缺失/損壞 Segment、WAL、checkpoint
- `repair` 移除缺失 Segment 參照、重算 checkpoint、隔離損壞 WAL
- Service 預設僅監聽本機，無資料庫級鑑權；跨機器需 `--host 0.0.0.0`

### 設計邊界

- 單機、單程序
- 不支援 JOIN / SQL / 分散式 / 複製
- 目前沒有線上 PITR、組提交、資料庫級 RBAC/TLS
- MVCC 版本歷史目前只在程序內保留
- Service 尚無跨請求事務協議

### 測試

```powershell
python -m unittest discover -s tests -v
```

完整格式與恢復規則見 [DESIGN.md](DESIGN.md)。

---

## English

### Quick Start

```python
from jsonlite_engine import JsonEngine

engine = JsonEngine(
    "data/products",
    cache_bytes=64 * 1024 * 1024,
    memtable_bytes=8 * 1024 * 1024,
    sync_writes=True,
    compact_segments=8,
)

engine.create_collection("products")
engine.put("products", "p1", {
    "name": "Example product",
    "price": 1999,
    "tags": ["new", "free-shipping"],
})

print(engine.get("products", "p1"))

with engine.transaction() as tx:
    tx.put("products", "p2", {"name": "Product 2", "price": 2999})
    tx.delete("products", "p1")

engine.flush()
engine.close()
```

### API

| Method | Description |
|---|---|
| `put(collection, doc_id, document)` | Auto-commit one document |
| `get(collection, doc_id)` | Read by ID and return a copy |
| `delete(collection, doc_id)` | Delete a document |
| `exists(collection, doc_id)` | Check existence |
| `scan(collection, limit=100, offset=0)` | Sequential scan |
| `count(collection)` | Document count |
| `create_collection(name)` | Register a collection |
| `list_collections()` | List collections |
| `transaction()` | Multi-document transaction |
| `snapshot()` | Read-only MVCC snapshot |
| `flush()` | Flush MemTable to a Segment |
| `compact()` | Merge Segments |
| `sync()` | fsync WAL |
| `stats()` | Runtime statistics |

### MVCC and Transactions

- A transaction pins `snapshot_seq` at start.
- It reads its own uncommitted writes.
- Commit performs write-write conflict detection.
- Conflicts raise `TransactionConflictError`.
- Use `tx.lock_row()` for read-modify-write protection.
- Row locks support wait timeouts and simple deadlock detection.
- Compaction is disabled while snapshots are active.
- Old versions are trimmed after all snapshots close.

```python
with engine.transaction() as tx:
    tx.lock_row("products", "p1", timeout=2.0)
    doc = tx.get("products", "p1")
    tx.put("products", "p1", {**doc, "stock": doc["stock"] - 1})
```

### Extended Types

JSONB supports:

- `Decimal`
- `datetime.date`
- `datetime.datetime`
- `uuid.UUID`

`JsonEngineStore.aggregate()` supports `count / sum / avg / min / max`; monetary values stay as Decimal.

`jsonlite_engine.engine.expression.evaluate()` provides a restricted math expression evaluator:

```python
from jsonlite_engine.engine.expression import evaluate
evaluate("price * quantity + tax", {
    "price": 19.9,
    "quantity": 3,
    "tax": 1.3,
})
```

### Indexes and Full-Text Search

- Secondary index snapshots: `indexes/*.pkl.gz`
- Index versions are validated with collection digests.
- Snapshots are loaded at startup and rebuilt in the background when stale.
- Full-text index: `indexes/fts/<table>/`
  - Character bigram postings
  - Sharded storage
  - Incremental `delta.bin`
  - No SQLite dependency

### Service

```powershell
python -m jsonlite_engine.engine.cli serve database\forum --port 7000
```

- Single-writer queue
- Multiple read workers
- Bounded-queue backpressure
- Per-IP token-bucket rate limiting
- `busy` / `rate_limited` error codes
- Graceful shutdown

For cross-machine access, bind the service to all interfaces:

```powershell
python -m jsonlite_engine.engine.cli serve database\forum --host 0.0.0.0 --port 7000
```

> The service has no authentication or TLS. Binding `0.0.0.0` lets any machine on the network connect; use it only on a trusted LAN.

### CLI

```powershell
python -m jsonlite_engine.engine.cli stats --root database\forum
python -m jsonlite_engine.engine.cli get --root database\forum posts <id>
python -m jsonlite_engine.engine.cli find --root database\forum posts --limit 20
python -m jsonlite_engine.engine.cli aggregate --root database\forum orders amount --agg sum
python -m jsonlite_engine.engine.cli group --root database\forum orders status amount --agg sum
python -m jsonlite_engine.engine.cli expr "price * quantity + tax" --file doc.json
python -m jsonlite_engine.engine.cli export --root database\forum posts --file posts.json
python -m jsonlite_engine.engine.cli import --root database\forum posts --file posts.json
python -m jsonlite_engine.engine.cli backup database\forum --to backup-dir
python -m jsonlite_engine.engine.cli restore backup-dir --to restored-dir
python -m jsonlite_engine.engine.cli fsck database\forum
python -m jsonlite_engine.engine.cli repair database\forum
```

Remote mode:

```powershell
python -m jsonlite_engine.engine.cli get --remote 127.0.0.1:7000 posts <id>
```

### Maintenance and Safety

- Only one process may open a data directory.
- Startup validates the manifest, Segment footers, and WAL.
- `fsck` checks missing/corrupt Segments, WAL, and checkpoint state.
- `repair` removes missing Segment references, recalculates the checkpoint, and isolates corrupt WAL.
- The service binds to localhost by default and has no database-level authentication; use `--host 0.0.0.0` for cross-machine access.

### Scope

- Single node, single process
- No JOIN / SQL / distributed mode / replication
- No online PITR, group commit, or database-level RBAC/TLS yet
- MVCC version history is in-process only
- The service protocol has no cross-request transaction protocol yet

### Tests

```powershell
python -m unittest discover -s tests -v
```

See [DESIGN.md](DESIGN.md) for format and recovery details.
