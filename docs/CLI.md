# CLI 使用

用法：

```bash
jsonlite [--root <目錄>] [--config <配置文件.json>] <命令> [參數...]
```

也可以使用環境變數 `JSONLITE_CONFIG` 指定配置文件。

## 資料命令

```bash
jsonlite --root ./data stats
jsonlite --root ./data tables
jsonlite --root ./data read-table articles
jsonlite --root ./data column-names articles

# 建表：欄位逗號分隔，--unique 可指定唯一欄位（可多個以逗號分隔）
jsonlite --root ./data create-table articles \
  --columns id,title,content,status,createdAt,tags \
  --unique id

# 加列 / 建索引 / 刪表
jsonlite --root ./data add-column articles summary
jsonlite --root ./data create-index articles status
jsonlite --root ./data create-index articles createdAt --unique   # 注意：--unique 是唯一約束參數
jsonlite --root ./data drop-table articles
```

> 目前 `create-index <表> <列>` 的 `--unique` 參數實際用於設定唯一欄位；排序／範圍索引由 `POST /api/schema/ensure` 的 `order` 計畫設定。

## 文檔讀寫

```bash
# 寫入（JSON 檔案內容必須是物件；未指定 doc_id 時使用文件內 _id，否則自動 UUID）
cat > doc.json <<'JSON'
{"_id":"a1","id":1,"title":"Hello","content":"world","status":1,"createdAt":"2026-01-01 10:00"}
JSON
jsonlite --root ./data put articles a1 --file doc.json

# 不指定 doc_id，使用檔案內 _id
jsonlite --root ./data put articles --file doc.json

# 讀取；--resolve-blobs 會把外置長字串還原
jsonlite --root ./data get articles a1 --resolve-blobs

# 局部更新
echo '{"status":2}' > patch.json
jsonlite --root ./data update articles a1 --file patch.json

# 刪除
jsonlite --root ./data delete articles a1
```

## 查詢

```bash
# 條件查詢 + 排序 + 分頁
jsonlite --root ./data find articles \
  --query '{"status":{"$eq":1}}' \
  --sort-by createdAt --reverse --limit 20 --offset 0

# 計數
jsonlite --root ./data count articles --query '{"status":{"$eq":1}}'

# 聚合：sum / avg / min / max / count
jsonlite --root ./data aggregate articles id --agg count --query '{"status":{"$eq":1}}'

# 分組聚合
jsonlite --root ./data group articles status id --agg count
```

查詢操作符：`$eq / $ne / $in / $has / $gt / $gte / $lt / $lte`。`$has` 僅用於陣列精確成員匹配。

## 匯入 / 匯出

```bash
jsonlite --root ./data export articles --file articles.json
jsonlite --root ./data import articles --file articles.json
```

- `export` 輸出 JSON 陣列。
- `import` 陣列中每個元素必須是物件；重複 `_id` 會報錯。

## 運算式與維護

```bash
# 安全運算式（--file 可為 - 從 stdin 讀取）
echo '{"price":100,"qty":3}' > expr.json
jsonlite --root ./data expr 'price * qty' --file expr.json

# 刷盤與合併 Segment（引擎運行中也使用 HTTP 寫入；離線維護需先停服務）
jsonlite --root ./data flush
jsonlite --root ./data compact

# 離線自檢與修復（服務停止時執行）
jsonlite --root ./data fsck
jsonlite --root ./data repair

# 離線備份與還原
jsonlite --root ./data backup --to ./backup-001
jsonlite restore ./backup-001 --to ./data-restored
```

## 啟動 HTTP 服務

```bash
jsonlite --config config.json --root ./data serve
# 指定埠：--http 127.0.0.1:9000
# 啟用自動備份：--backup-dir ./backups --backup-interval 300s --backup-keep 7
# 多資料庫：--databases-dir ./databases
```

## 選項與覆蓋順序

存儲配置可用 CLI 參數或環境變數覆蓋配置文件，順序為：

**CLI 參數 > 環境變數 > 配置文件 > 內建預設**

常見選項：`--cache-bytes`、`--memtable-bytes`、`--wal-bytes`、`--blob-threshold`、`--compact-segments`、`--index-save-interval-secs`、`--write-queue-capacity`、`--write-queue-bytes`、`--write-batch-max`、`--write-batch-window-ms`、`--write-queue-timeout-ms`。詳見 [CONFIG.md](CONFIG.md)。
