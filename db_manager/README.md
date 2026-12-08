# JSONLite 資料庫管理工具 / JSONLite DB Manager

以 Python 標準庫 Tkinter 撰寫的桌面資料庫管理工具。  
A desktop database manager built with the Python standard library and Tkinter.

---

## 繁體中文

### 啟動

```powershell
cd D:\code\test\aa123
python db_manager\app.py
```

或：

```powershell
python -m db_manager
```

也可指定資料目錄：

```powershell
python db_manager\app.py database\forum
```

未指定時預設開啟 `database/forum`。

### 功能

- 左側資料表列表：表名、記錄數、欄位數
- 右側記錄瀏覽：動態欄位、水平/垂直捲動、斑馬紋
- JSON 查詢條件、排序、倒序、分頁
- 雙擊或 `Ctrl+E` 編輯完整 JSON
- 新增、編輯、批次刪除記錄
- 複製記錄 JSON / 複製 `_id`
- 建立表、新增欄位、建立索引、設定唯一欄位
- 輸入表名確認後刪除表
- Blob 大欄位顯示與按需展開
- 匯入 / 匯出 JSON
- 資料庫統計、磁碟用量、開啟資料目錄

### 雙核心支援

工具會自動辨識：

- 舊版 `JsonDatabase` 目錄
- 新版 `manifest.json` 的 `jsonlite-engine` 目錄

新版使用 `JsonEngineStore`，舊版使用 `JsonDatabase`。

### 查詢條件

```json
{"status": "active"}
```

```json
{"created_at": {"$gte": "2026-01-01T00:00:00"}}
```

支援 `$gt`、`$gte`、`$lt`、`$lte`、`$eq`、`$ne`、`$in`。

### 快捷鍵

| 快捷鍵 | 功能 |
|---|---|
| `Ctrl+O` | 開啟資料庫 |
| `Ctrl+N` | 新增記錄 |
| `Ctrl+E` | 編輯記錄 |
| `Ctrl+F` | 聚焦查詢 |
| `F5` | 重新載入 |
| `Delete` | 刪除選取記錄 |
| `Ctrl+Enter` | 儲存記錄 JSON |

### 設計說明

- 舊庫使用同步落盤；新庫使用 WAL + 同步提交。
- 差異保存：只提交變更欄位，未改動的大欄位不重寫。
- 更新/刪除後回收無引用 blob。
- 新庫查詢在索引未建立時可能較慢；`ForumService` 會設定索引計畫。
- 記錄編輯器使用完整 JSON 物件；刪除鍵值等於清空為 `null`。

### 注意

- JSONLite 是單程序資料庫。
- Service 執行時，不要用本工具直接開啟同一個資料庫目錄；請使用 Service 或遠端 CLI。
- 修改資料前請先停止正在使用該資料庫的服務。

---

## English

### Run

```powershell
cd D:\code\test\aa123
python db_manager\app.py
```

Or:

```powershell
python -m db_manager
```

Specify a data directory:

```powershell
python db_manager\app.py database\forum
```

The default is `database/forum`.

### Features

- Left-hand table list with record and column counts
- Dynamic record grid with scrolling and zebra rows
- JSON query filters, sorting, reverse order, and pagination
- Double-click or `Ctrl+E` to edit full JSON
- Create, edit, and bulk delete records
- Copy record JSON / copy `_id`
- Create tables, add columns, create indexes, set unique columns
- Delete a table after typing its name
- Blob display and on-demand expansion
- JSON import/export
- Database statistics, disk usage, and open-data-folder action

### Dual Backend Support

The tool automatically detects:

- Legacy `JsonDatabase` directories
- New `jsonlite-engine` directories with `manifest.json`

The new backend uses `JsonEngineStore`; the legacy backend uses `JsonDatabase`.

### Query Filters

```json
{"status": "active"}
```

```json
{"created_at": {"$gte": "2026-01-01T00:00:00"}}
```

Supports `$gt`, `$gte`, `$lt`, `$lte`, `$eq`, `$ne`, and `$in`.

### Shortcuts

| Shortcut | Action |
|---|---|
| `Ctrl+O` | Open database |
| `Ctrl+N` | New record |
| `Ctrl+E` | Edit record |
| `Ctrl+F` | Focus query |
| `F5` | Reload |
| `Delete` | Delete selected records |
| `Ctrl+Enter` | Save record JSON |

### Design Notes

- The legacy backend writes synchronously; the new backend uses WAL with synchronous commits.
- Diff-based saves: only changed columns are submitted.
- Unreferenced blobs are collected after updates and deletes.
- New-backend queries can be slow before indexes are built; `ForumService` sets index plans.
- The record editor uses complete JSON objects; deleting a key clears the column to `null`.

### Notes

- JSONLite is a single-process database.
- While the service is running, do not open the same data directory with this tool; use the service or the remote CLI.
- Stop any service using the database before modifying data.
