# JSONLite Engine

A lightweight, zero-dependency embedded JSONB document database with WAL, MVCC snapshots, row locks, indexes, full-text search, a CLI, and an optional TCP service.

---

## 繁體中文

### 專案定位

JSONLite Engine 是單機、單程序、嵌入式優先的 JSONB 文件資料庫。目標是讓小型論壇、企業內部系統、課程設計與原型可以「開箱即用」，不追求分散式、複製、HA、JOIN 或大型資料倉儲架構。

目前已用 10 萬筆文章資料驗證可運行。

### 主要能力

- JSON 邏輯模型，JSONB 二進位儲存
- WAL、崩潰恢復、程序獨佔鎖
- MVCC 讀取快照、寫入衝突偵測、行鎖與死鎖偵測
- 按需載入與有界快取
- 二級索引、排序索引、索引持久化、背景預熱
- 自研分片全文索引，不使用 SQLite
- Decimal、日期、時間、UUID 型別
- 聚合、分組聚合、受限數學表達式
- CLI：本地端與遠端模式
- 可選 TCP Service：單寫入佇列、多讀取執行緒、背壓、限流
- `fsck` / `repair` 維護命令

### 安裝

從原始碼安裝：

```powershell
pip install -e .
```

從 PyPI 安裝（發佈後）：

```powershell
pip install jsonlite-engine
```

Python 匯入名稱：

```python
from jsonlite_engine import JsonEngine
```

### 快速開始

```python
from jsonlite_engine import JsonEngine

engine = JsonEngine("data/demo")
engine.create_collection("products")
engine.put("products", "p1", {
    "name": "範例商品",
    "price": 1999,
    "stock": 10,
})

print(engine.get("products", "p1"))

with engine.transaction() as tx:
    tx.lock_row("products", "p1")
    doc = tx.get("products", "p1")
    tx.put("products", "p1", {**doc, "stock": doc["stock"] - 1})

engine.close()
```

### CLI

```powershell
jdb stats --root database\forum
jdb get --root database\forum posts <id>
jdb find --root database\forum posts --limit 20
jdb aggregate --root database\forum orders amount --agg sum
jdb fsck database\forum
jdb repair database\forum
```

若尚未安裝，也可以直接執行：

```powershell
python -m jsonlite_engine.engine.cli stats --root database\forum
```

### Service

```powershell
jdb serve database\forum --port 7000
```

Service 提供：

- 單寫入佇列
- 多讀取執行緒
- 有界佇列背壓
- 每個 IP 的權杖桶限流
- `busy` / `rate_limited` 與 `retry_after_ms`
- 優雅關閉

遠端命令列：

```powershell
jdb find --remote 127.0.0.1:7000 posts --limit 20
```

> Service 預設只監聽 `127.0.0.1`，目前沒有資料庫級鑑權。請勿直接暴露到公網。

跨機器使用時，Service 必須改聽所有網卡：

```powershell
jdb serve database\forum --host 0.0.0.0 --port 7000
```

客戶端改成 Service 的實際 IP：

```powershell
jdb find --remote 192.168.1.10:7000 posts --limit 20
```

> `0.0.0.0` 會讓同網段任何機器都能連入，Service 沒有帳號、TLS 或加密。  
> 只建議在受信任內網使用，或放在有鑑權的反向代理之後。

### 論壇與圖書館

兩個範例應用都支援本地嵌入式模式與遠端 Service 模式，也都可以選擇只監聽本機或開放區域網路。

論壇：

```powershell
# 終端機 1
jdb serve database\forum --port 7000

# 終端機 2
python forum_app\server.py --remote 127.0.0.1:7000
```

要讓其他電腦連入論壇：

```powershell
python forum_app\server.py --host 0.0.0.0 --port 8090 --remote 127.0.0.1:7000
```

啟動訊息會列出可用網址，例如 `http://192.168.1.10:8090`。

圖書館：

```powershell
# 終端機 1
jdb serve database\library_web --port 7001

# 終端機 2
python library_app\server.py --remote 127.0.0.1:7001
```

要讓其他電腦連入圖書館：

```powershell
python library_app\server.py --host 0.0.0.0 --port 8080 --remote 127.0.0.1:7001
```

遠端模式也可以用環境變數 `FORUM_REMOTE` / `LIBRARY_REMOTE`；網路監聽位址可用 `FORUM_HOST` / `LIBRARY_HOST`。

### 資料目錄

```text
database/forum/
  manifest.json
  segments/*.jdb
  wal/*.wal
  blobs/**/*.blob
  indexes/
    *.pkl.gz
    fts/<table>/
```

`segments/`、`wal/`、`manifest.json`、`blobs/` 是資料來源；`indexes/` 是可重建的衍生索引。

### 能力邊界

- 單機、單程序
- 單寫入佇列
- 不支援 JOIN / SQL
- 不支援分散式、複製、唯讀副本
- Service 無鑑權與 TLS，預設僅限本機
- 10 萬級已驗證；更大規模請先做基準測試
- 同一資料目錄只允許一個程序開啟
- Service 執行時，CLI 與管理工具請使用 `--remote`

### 測試

```powershell
python -m unittest discover -s tests -v
```

### 授權

Apache License 2.0。法律文字以 [LICENSE](LICENSE) 英文原文為準。

---

## English

### Positioning

JSONLite Engine is a single-node, single-process, embedded-first JSONB document database. It targets small forums, internal tools, coursework, and prototypes. It intentionally does not try to be a distributed database, a replication/HA system, a JOIN engine, or a large data warehouse.

It has been tested with 100,000 forum posts.

### Features

- JSON logical model, binary JSONB storage
- WAL, crash recovery, and a process-wide exclusive lock
- MVCC read snapshots, write-conflict detection, row locks, and deadlock detection
- Lazy loading and a bounded cache
- Secondary/order indexes, persisted index snapshots, and background warm-up
- Custom sharded full-text index; no SQLite
- Decimal, date, datetime, and UUID types
- Aggregation, grouped aggregation, and a restricted math expression evaluator
- CLI with local and remote modes
- Optional TCP service: single-writer queue, read workers, backpressure, rate limiting
- `fsck` / `repair` maintenance commands

### Installation

From source:

```powershell
pip install -e .
```

From PyPI after release:

```powershell
pip install jsonlite-engine
```

Import name:

```python
from jsonlite_engine import JsonEngine
```

### Quick Start

```python
from jsonlite_engine import JsonEngine

engine = JsonEngine("data/demo")
engine.create_collection("products")
engine.put("products", "p1", {
    "name": "Example product",
    "price": 1999,
    "stock": 10,
})

print(engine.get("products", "p1"))

with engine.transaction() as tx:
    tx.lock_row("products", "p1")
    doc = tx.get("products", "p1")
    tx.put("products", "p1", {**doc, "stock": doc["stock"] - 1})

engine.close()
```

### CLI

```powershell
jdb stats --root database\forum
jdb get --root database\forum posts <id>
jdb find --root database\forum posts --limit 20
jdb aggregate --root database\forum orders amount --agg sum
jdb fsck database\forum
jdb repair database\forum
```

Without installing:

```powershell
python -m jsonlite_engine.engine.cli stats --root database\forum
```

### Service

```powershell
jdb serve database\forum --port 7000
```

The service provides:

- Single-writer queue
- Multiple read workers
- Bounded-queue backpressure
- Per-IP token-bucket rate limiting
- `busy` / `rate_limited` with `retry_after_ms`
- Graceful shutdown

Remote CLI:

```powershell
jdb find --remote 127.0.0.1:7000 posts --limit 20
```

> The service binds to `127.0.0.1` by default and currently has no database-level authentication. Do not expose it to the public internet.

For cross-machine use, bind the service to all interfaces:

```powershell
jdb serve database\forum --host 0.0.0.0 --port 7000
```

Point clients at the service's real IP:

```powershell
jdb find --remote 192.168.1.10:7000 posts --limit 20
```

> `0.0.0.0` lets any machine on the network connect. The service has no accounts, TLS, or encryption.  
> Use it only on a trusted LAN or behind an authenticating reverse proxy.

### Forum and Library

Both demo applications support embedded mode and remote service mode, and either can listen on localhost only or on the LAN.

Forum:

```powershell
# Terminal 1
jdb serve database\forum --port 7000

# Terminal 2
python forum_app\server.py --remote 127.0.0.1:7000
```

To let other machines connect to the forum:

```powershell
python forum_app\server.py --host 0.0.0.0 --port 8090 --remote 127.0.0.1:7000
```

The startup message lists the available URLs, for example `http://192.168.1.10:8090`.

Library:

```powershell
# Terminal 1
jdb serve database\library_web --port 7001

# Terminal 2
python library_app\server.py --remote 127.0.0.1:7001
```

To let other machines connect to the library:

```powershell
python library_app\server.py --host 0.0.0.0 --port 8080 --remote 127.0.0.1:7001
```

Remote mode also supports the `FORUM_REMOTE` / `LIBRARY_REMOTE` environment variables; the listen address can be set with `FORUM_HOST` / `LIBRARY_HOST`.

### Data Layout

```text
database/forum/
  manifest.json
  segments/*.jdb
  wal/*.wal
  blobs/**/*.blob
  indexes/
    *.pkl.gz
    fts/<table>/
```

`segments/`, `wal/`, `manifest.json`, and `blobs/` are source data. `indexes/` is a rebuildable derived index.

### Limitations

- Single node, single process
- One writer queue
- No JOIN / SQL
- No distributed mode, replication, or read replicas
- The service has no authentication or TLS; local use only by default
- 100k records validated; benchmark first for larger workloads
- Only one process may open a data directory
- While the service is running, use `--remote` for CLI and admin tools

### Tests

```powershell
python -m unittest discover -s tests -v
```

### License

Apache License 2.0. The English text in [LICENSE](LICENSE) is authoritative.
