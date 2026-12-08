# JSONLite Engine Design

設計與磁碟格式說明。  
Storage formats and design notes.

---

## 繁體中文

### 目標

- JSON 作為邏輯模型
- JSONB 作為實體格式
- WAL + 崩潰恢復
- MVCC 讀取快照與寫入衝突偵測
- 按需載入與有界快取
- 二級索引、排序索引與全文索引
- 可選的單寫入 Service

### 非目標

- JOIN / SQL
- 分散式、複製、HA
- 跨分片事務
- 大型企業級權限與審計

### 整體架構

```text
JSON API
  ↓
Transaction / Snapshot
  ↓
WAL（追加 + fsync）
  ↓
MemTable（有界）
  ↓
不可變 Segment（JSONB + footer 索引）
  ↓
Manifest（原子更新）
  ↓
有界 LRU 文件快取
```

### JSONB 標籤

| 標籤 | 型別 | 編碼 |
|---|---|---|
| `0x00` | null | 無 |
| `0x01` | false | 無 |
| `0x02` | true | 無 |
| `0x03` | int | zigzag varint |
| `0x04` | float | 8-byte IEEE754 |
| `0x05` | string | varint 長度 + UTF-8 |
| `0x06` | array | varint 數量 + 元素 |
| `0x07` | object | varint 數量 + 鍵 + 值 |
| `0x08` | decimal | 字串 |
| `0x09` | datetime | ISO 8601 字串 |
| `0x0A` | date | ISO 日期字串 |
| `0x0B` | uuid | UUID 字串 |

頂層文件必須是 JSON 物件，最大嵌套深度 256。

### Segment 格式

```text
[Header]
  "JDBSEG1"
  u16 version

[Record]
  u32 body_len
  u32 crc32(body)
  body:
    u8  flags        1=put, 2=tombstone
    u64 seq
    u32 coll_len + collection
    u32 id_len + doc_id
    u32 data_len + JSONB

[Footer]
  "JDBIDX1"
  u16 version
  u32 count
  count * (
    u32 coll_len + collection
    u32 id_len + doc_id
    u64 offset
    u32 length
    u64 seq
    u8  flags
  )
  u32 footer_crc
  u32 footer_len
```

Segment 建立後不可變。開啟時只載入 footer 索引，不讀取文件正文。

### WAL

```text
[Header]
  "JDBWAL1"
  u16 version

[Record]
  u32 payload_len
  u32 crc32(payload)
  payload:
    u64 txid
    u8  op            1=put, 2=delete, 3=commit
    u32 coll_len + collection
    u32 id_len + doc_id
    u32 data_len + JSONB
```

同一個 txid 的 ops 連續寫入，最後寫 commit。恢復時只套用有 commit 的交易。尾部不完整記錄會忽略並截斷。

### Manifest

`manifest.json` 使用原子替換：

```json
{
  "format": "jsonlite-engine",
  "version": 1,
  "checkpoint_lsn": 3,
  "next_lsn": 4,
  "segments": ["segments/seg-...jdb"],
  "wal_file": "wal/wal-...wal",
  "collections": ["products"]
}
```

### 交易與 MVCC

- 交易開始時固定 `snapshot_seq`
- 讀取依版本鏈尋找 `seq <= snapshot_seq` 的最新版本
- 寫入先進入 staged ops
- commit 時取得寫入鎖，檢查每個 key 是否在快照後被修改
- 衝突則回滾
- commit 成功後寫 WAL、套用 MemTable、更新版本鏈
- 行鎖以文件為粒度，支援等待逾時與死鎖偵測
- 有活動快照時不執行 compaction
- 快照全部關閉後裁剪舊版本

### 崩潰恢復

```text
讀取 Manifest
  → 載入 Segment footer
  → 讀取目前 WAL
  → 只重放 txid > checkpoint_lsn 且已 commit 的交易
  → 截斷 WAL 尾部
  → 開啟 WAL 繼續追加
```

崩潰點與結果：

| 崩潰點 | 結果 |
|---|---|
| WAL 寫入中途 | 尾部忽略，交易未提交 |
| WAL fsync 後、套用前 | 重啟重放 |
| MemTable 已套用、未刷盤 | 重啟重放 |
| Segment 寫完、manifest 未更新 | 舊 manifest 有效，孤兒 Segment 清理 |
| manifest 更新後、舊 WAL 刪除前 | 新 manifest 有效 |

### Flush 與 Compaction

- MemTable 超過 `memtable_bytes` 時刷成 Segment
- 同時建立新 WAL，更新 manifest checkpoint
- Compaction 合併所有 Segment，只保留最新版本
- 有活動快照時禁止 Compaction

### 索引

- 等值索引：`value key -> doc_ids`
- 排序索引：`(sort_value, doc_id)`
- 索引快照：`indexes/<table>.pkl.gz`
- 索引版本使用集合摘要校驗
- 啟動時載入快照；版本不符則背景重建
- 寫入時同步更新已建立索引

### 全文索引

- 只索引超長 `content`
- 目錄：`indexes/fts/<table>/manifest.json`
- 分片：`shard-<uuid>.pkl.gz`
- 分片內容：文件文字 + 字元 bigram 倒排
- 增量：`delta.bin`
- 搜尋時逐分片讀取、取交集、再驗證原字串
- 不依賴 SQLite

### 快取與分片

- 文件正文按需載入
- 有界 LRU 快取
- 元資料常駐，正文不常駐
- 支援邏輯分片與多讀取執行緒
- Service 使用有界寫入佇列與讀取信號量

### 目前限制

- 單機、單程序
- MVCC 版本歷史只在程序內保留
- 無線上 PITR、組提交、複製
- Service 尚無鑑權與 TLS
- 無跨請求交易協議

---

## English

### Goals

- JSON as the logical model
- JSONB as the physical format
- WAL and crash recovery
- MVCC read snapshots and write-conflict detection
- Lazy loading and a bounded cache
- Secondary/order indexes and full-text search
- Optional single-writer service

### Non-Goals

- JOIN / SQL
- Distributed mode, replication, HA
- Cross-shard transactions
- Enterprise-grade RBAC and auditing

### Architecture

```text
JSON API
  ↓
Transaction / Snapshot
  ↓
WAL (append + fsync)
  ↓
MemTable (bounded)
  ↓
Immutable Segment (JSONB + footer index)
  ↓
Manifest (atomic update)
  ↓
Bounded LRU document cache
```

### JSONB Tags

| Tag | Type | Encoding |
|---|---|---|
| `0x00` | null | none |
| `0x01` | false | none |
| `0x02` | true | none |
| `0x03` | int | zigzag varint |
| `0x04` | float | 8-byte IEEE754 |
| `0x05` | string | varint length + UTF-8 |
| `0x06` | array | varint count + items |
| `0x07` | object | varint count + key + value |
| `0x08` | decimal | string |
| `0x09` | datetime | ISO 8601 string |
| `0x0A` | date | ISO date string |
| `0x0B` | uuid | UUID string |

Top-level documents must be JSON objects. Maximum nesting depth is 256.

### Segment Format

```text
[Header]
  "JDBSEG1"
  u16 version

[Record]
  u32 body_len
  u32 crc32(body)
  body:
    u8  flags        1=put, 2=tombstone
    u64 seq
    u32 coll_len + collection
    u32 id_len + doc_id
    u32 data_len + JSONB

[Footer]
  "JDBIDX1"
  u16 version
  u32 count
  count * (
    u32 coll_len + collection
    u32 id_len + doc_id
    u64 offset
    u32 length
    u64 seq
    u8  flags
  )
  u32 footer_crc
  u32 footer_len
```

Segments are immutable after creation. Startup loads only footer indexes, not document bodies.

### WAL

```text
[Header]
  "JDBWAL1"
  u16 version

[Record]
  u32 payload_len
  u32 crc32(payload)
  payload:
    u64 txid
    u8  op            1=put, 2=delete, 3=commit
    u32 coll_len + collection
    u32 id_len + doc_id
    u32 data_len + JSONB
```

Ops for one txid are written contiguously, followed by a commit. Recovery applies only committed transactions. An incomplete tail is ignored and truncated.

### Manifest

`manifest.json` is replaced atomically:

```json
{
  "format": "jsonlite-engine",
  "version": 1,
  "checkpoint_lsn": 3,
  "next_lsn": 4,
  "segments": ["segments/seg-...jdb"],
  "wal_file": "wal/wal-...wal",
  "collections": ["products"]
}
```

### Transactions and MVCC

- A transaction pins `snapshot_seq` at start.
- Reads use the version chain to find the newest version with `seq <= snapshot_seq`.
- Writes are staged first.
- Commit acquires the write lock and checks whether any key changed after the snapshot.
- Conflicts abort the transaction.
- On success, commit appends WAL, applies to MemTable, and updates the version chain.
- Row locks are per document and support wait timeouts and deadlock detection.
- Compaction is disabled while snapshots are active.
- Old versions are trimmed after all snapshots close.

### Crash Recovery

```text
Read Manifest
  → load Segment footers
  → read current WAL
  → replay only committed txid > checkpoint_lsn
  → truncate an incomplete WAL tail
  → reopen WAL for append
```

| Crash point | Result |
|---|---|
| Mid-WAL write | tail ignored; transaction not committed |
| After WAL fsync, before apply | replay on restart |
| MemTable applied, not flushed | replay on restart |
| Segment written, manifest not updated | old manifest valid; orphan Segment cleaned |
| Manifest updated, old WAL not deleted | new manifest valid |

### Flush and Compaction

- MemTable flushes to a Segment when it exceeds `memtable_bytes`.
- A new WAL is created and the manifest checkpoint is updated.
- Compaction merges all Segments and keeps only the latest versions.
- Compaction is disabled while snapshots are active.

### Indexes

- Equality index: `value key -> doc_ids`
- Order index: `(sort_value, doc_id)`
- Snapshot: `indexes/<table>.pkl.gz`
- Index version is validated with a collection digest.
- Snapshots load at startup; stale versions rebuild in the background.
- Writes update built indexes synchronously.

### Full-Text Index

- Indexes only long `content`
- Directory: `indexes/fts/<table>/manifest.json`
- Shards: `shard-<uuid>.pkl.gz`
- Each shard stores document text and character-bigram postings
- Delta: `delta.bin`
- Search reads shards one at a time, intersects postings, and verifies substrings
- No SQLite dependency

### Cache and Sharding

- Document bodies load lazily
- Bounded LRU cache
- Metadata is resident; bodies are not
- Logical sharding and multiple read workers
- The service uses a bounded write queue and read semaphore

### Current Limits

- Single node, single process
- MVCC history is in-process only
- No online PITR, group commit, or replication
- No service authentication or TLS
- No cross-request transaction protocol
