# 維運、備份與故障處理

## 資料目錄結構

```text
<root>/
  manifest.json            # 版本與 segment/WAL 清單
  segments/*.jdb           # 不可變資料段
  wal/*.wal                # 預寫日誌（WAL 超過 walBytes 自動輪轉）
  indexes/*.idx.gz         # 記憶體二級索引快照（可重建）
  blobs/<table>/*.blob     # 外置長字串
  tantivy/                 # Tantivy 全文索引（可重建）
  .lock                    # 單進程鎖
```

## 備份與還原

### 在線備份
- 自動：配置文件 `backup.dir`、`backup.intervalSecs`、`backup.keep`
- 手動：`POST /api/backup/run`
- 狀態：`GET /api/backup/status` / `GET /api/backup/list`
- 驗證：`POST /api/backup/verify`（還原到臨時目錄 + fsck；可指定 `{"name":"backup-..."}`）

備份流程會在維護鎖內複製 manifest 與 WAL，segment 與 blob 因不可變採用硬連結（跨檔案系統自動回退複製），因此速度很快；索引快照與 FTS 不複製，還原後可重建。

### 離線備份 / 還原
必須先停止服務：

```bash
jsonlite --root <data> backup --to <backup-dir>
jsonlite restore <backup-dir> --to <new-data-dir>
```

## 自檢與修復

```bash
# 需停服務，會取得 .lock
jsonlite --root <data> fsck
jsonlite --root <data> repair
```

- `fsck` 檢查 manifest、segment、WAL 完整性並回報 issues/warnings。
- `repair` 修復可處理的 manifest / WAL 問題；操作前仍建議先保留原始目錄副本。

## 崩潰恢復

- WAL 寫入有校驗；進程被強制終止後，重新啟動會截斷不完整尾部並恢復已提交事務。
- 測試紀錄：10k 並發批次寫入後，寫入中 `SIGKILL`，重啟後已提交資料保留，`fsck ok=true, issues=[]`。

## 維護命令與索引

```bash
# 刷盤 / 合併 segment（離線建議停服務）
jsonlite --root <data> flush
jsonlite --root <data> compact

# 重建全文索引（HTTP 服務中可直接呼叫）
curl -X POST http://127.0.0.1:8787/api/search/reindex
```

- 索引快照可刪除（`indexes/*.idx.gz`）後由引擎重建；但需停服務操作。
- 不要手動修改 `manifest.json`、segment、WAL 或 blob 檔案。

## 監控指標

- `GET /api/health`：表清單、備份狀態、寫隊列
- `GET /api/stats`：documents、segments、cache（bytes/entries/evictions/hit_rate）、blob 統計
- `GET /api/write-queue/stats`：accepted/rejected/full/timeouts/avgWait/avgExec

## 常見問題排查

| 症狀 | 可能原因與處理 |
|---|---|
| 啟動報 `資料庫正在被其他進程使用` | 同一資料目錄已有引擎在跑（`.lock`）；先停掉另一個進程 |
| 寫入回 `寫隊列已滿` / `逾時` | 瞬時寫入太多，隊列滿背壓；調大 `writeQueue`、減少批次大小、呼叫端重試 |
| 查詢報 `排序列不存在` / `查詢列不存在` | schema 未定義該欄位；先用 `/api/schema/ensure` 補列 |
| 寫入報 `未知列` | 文件包含 schema columns 以外的欄位 |
| 查詢回 0 筆但確定有資料 | 檢查型別：`status` 若存整數 1，查詢也要用整數 `1` 而不是字串 `"1"`；城市等陣列欄位要用 `$has` |
| 搜尋不到全文 | 確認 `/api/schema/ensure` 的 `text` 計畫包含該欄位，並呼叫 `/api/search/reindex` |
| 備份端點 400 | 未啟用備份：配置 `backup.dir` 或 `--backup-dir` |
| 多資料庫端點 400 | 啟動時未設定 `--databases-dir` |
| 服務啟動後記憶體升高 | 正常；cache 上限由 `cacheBytes` 控制，可調低或觀察 `/api/stats` 的 evictions |

## 效能調校建議

- 128MB cache 足夠數萬筆小型文檔；依主機記憶體調整 `cacheBytes`。
- 寫多讀少可調大 `writeQueue.batchWindowMs` / `batchMax` 讓 group commit 更有效，但會增加單筆延遲。
- 排序／範圍查詢欄位放進 schema `order` 計畫，可避免第一次查詢現場建索引。
- 大文檔或多長文字可調低 `blobThreshold` 讓長字串外置，減少主索引記憶體。
