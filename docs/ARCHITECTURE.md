# 架構概覽

## 分層

```text
應用程式 / 客戶端
      │ HTTP JSON (/api/*)
      ▼
jsonlite HTTP Server（Rust，單進程）
      ├─ 寫路徑：WriteQueue → 唯一 writer 線程 → group commit
      │     ├─ engine：WAL append → memtable → segment
      │     ├─ ColumnIndex / BTreeMap 有序索引 / TextIndex
      │     └─ Tantivy FTS upsert
      └─ 讀路徑：並發查詢（結構化 / 範圍 / 排序 / keyset / FTS）
```

## 儲存引擎

- **JSONB 文檔**：按 `_id` 儲存，segment 不可變；更新以新版本 + WAL 記錄，compaction 時合併。
- **WAL**：事務提交寫入 WAL；支援 group commit（寫隊列每批一次 fsync）；達到 `walBytes` 或 memtable 滿時刷盤輪轉。
- **二級索引**
  - `ColumnIndex`：`values` + `eq` HashMap + `ordered: BTreeMap<SortKey, BTreeSet<doc_id>>`
  - 等值查詢走 `eq`；範圍／排序／keyset 走 BTreeMap
  - 索引快照 `indexes/*.idx.gz` 可重建
- **全文檢索**：Tantivy 嵌入式索引（`tantivy/`），欄位由 schema `text` 計畫決定；可透過 `/api/search/reindex` 重建。
- **blob**：長字串外置到 `blobs/<table>/*.blob`，讀取時依 `resolveBlobs` 還原。
- **寫隊列**：有界（命令數 + 位元組）、優先級隊列、批次 group commit；滿了即時拒絕（背壓）。
- **原子批次**：`/api/batch` 於單一 Transaction 提交，任一操作失敗全回滾；提交後同步索引與 FTS。
- **備份**：維護鎖內複製 manifest / WAL；不可變 segment / blob 以硬連結備份（跨裝置回退複製）；`backup/verify` 會還原並 fsck。

## 讀寫模型

- 寫入串行化（唯一 writer），讀取並發直讀；寫入成功回傳後下一個讀取立即可見。
- 讀寫共享少量短鎖（引擎 state、索引鎖）；flush / compaction / fsync 期間讀取可能短暫等待。
- 不是多 writer / 分片 / 讀寫分離副本架構；目前適合單機、中小型應用的 JSON 文檔存儲。
