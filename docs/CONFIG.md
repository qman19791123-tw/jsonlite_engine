# 配置檔參考

JSONLite 引擎的所有運行參數都放在配置文件，**修改配置後只需重啟服務，不需要重新編譯**。

## 載入方式

```bash
jsonlite --config /path/to/jsonlite.json --root ./data serve
# 或
JSONLITE_CONFIG=/path/to/jsonlite.json jsonlite --root ./data serve
```

優先順序：**CLI 參數 > 環境變數 > 配置文件 > 內建預設**。

完整範例見倉庫根目錄 `config.example.json`。

## storage

| 欄位 | 型別 | 預設 | 說明 |
|---|---|---|---|
| `cacheBytes` | int | 134217728（128MB） | Block Cache 上限（bytes），按資料量 lazy 使用 |
| `memtableBytes` | int | 16777216（16MB） | MemTable 刷盤閾值（bytes） |
| `walBytes` | int | 4194304（4MB） | WAL 輪轉閾值（bytes） |
| `blobThreshold` | int | 150 | 字串超過此字元數外置為 blob；`<=0` 關閉 |
| `syncWrites` | bool | true | 是否同步 WAL fsync（關閉可提升寫入速度但斷電可能遺失最近寫入） |
| `compactSegments` | int | 8 | 達到多少 segment 自動 compaction；0 關閉 |
| `indexSaveIntervalSecs` | int | 30 | 記憶體索引快照背景保存間隔（秒） |

## backup

| 欄位 | 型別 | 預設 | 說明 |
|---|---|---|---|
| `dir` | string | 無 | 備份目錄；不設定則關閉自動備份 |
| `intervalSecs` | int | 300 | 自動備份間隔（秒） |
| `keep` | int | 7 | 保留備份份數 |

## writeQueue

| 欄位 | 型別 | 預設 | 說明 |
|---|---|---|---|
| `maxCommands` | int | 1024 | 寫隊列最大待處理命令數 |
| `maxBytes` | int | 33554432 | 寫隊列最大位元組 |
| `batchMax` | int | 200 | 單批最大命令數 |
| `batchWindowMs` | int | 3 | 等批時間窗口（ms） |
| `submitTimeoutMs` | int | 5000 | 命令在隊列等待超時（ms） |

隊列滿或超時會拒絕寫入並回傳錯誤，屬於背壓保護，不會丟棄成半寫狀態。

## server

| 欄位 | 型別 | 預設 | 說明 |
|---|---|---|---|
| `http` | string | `127.0.0.1:8787` | HTTP 監聽地址（CLI `--http` 可覆蓋） |
| `databasesDir` | string | 無 | 多資料庫目錄；設定後啟用 `/api/databases` 與 `/api/db/{name}/*` |

## 常用環境變數 / CLI 參數

| 環境變數 | CLI 參數 | 說明 |
|---|---|---|
| `JSONLITE_CONFIG` | `--config` | 配置文件路徑 |
| `JSONLITE_CACHE_BYTES` | `--cache-bytes` | Block Cache bytes |
| `JSONLITE_MEMTABLE_BYTES` | `--memtable-bytes` | MemTable bytes |
| `JSONLITE_WAL_BYTES` | `--wal-bytes` | WAL 輪轉 bytes |
| `JSONLITE_BLOB_THRESHOLD` | `--blob-threshold` | blob 外置門檻 |
| `JSONLITE_COMPACT_SEGMENTS` | `--compact-segments` | 自動 compaction 閾值 |
| `JSONLITE_INDEX_SAVE_INTERVAL_SECS` | `--index-save-interval-secs` | 索引快照間隔 |
| `JSONLITE_SYNC_WRITES` | — | `true` / `false` |
| `JSONLITE_BACKUP_DIR` | `--backup-dir` | 備份目錄 |
| `JSONLITE_BACKUP_INTERVAL` / `JSONLITE_BACKUP_INTERVAL_SECS` | `--backup-interval` | 備份間隔（如 `300`、`5m`） |
| `JSONLITE_BACKUP_KEEP` | `--backup-keep` | 保留份數 |
| `JSONLITE_DATABASES_DIR` | `--databases-dir` | 多資料庫目錄 |

寫隊列 CLI 參數：`--write-queue-capacity`、`--write-queue-bytes`、`--write-batch-max`、`--write-batch-window-ms`、`--write-queue-timeout-ms`。
