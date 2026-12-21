# HTTP API 參考

Base URL：`http://127.0.0.1:8787`

所有回應使用統一包裝：

```json
{ "ok": true, "data": ... }
```

失敗時：

```json
{ "ok": false, "error": "錯誤訊息" }
```

錯誤使用對應 HTTP 狀態碼（400 驗證失敗、404 不存在、409 衝突、500 內部錯誤等）。

> 引擎沒有帳號認證；預設只綁 `127.0.0.1`。若要對外提供服務，請由應用層或反向代理做認證與限流。

## 文件 ID 與資料模型

- 每篇文檔是 JSON Object；系統主鍵欄位是 `_id`（字串）。
- 新增時可以帶 `_id`；未帶時由引擎自動產生 UUID。`id` 只是普通欄位，不會自動成為 `_id`（除非應用層自行維護）。
- 更新與刪除路徑中的 `{id}` 對應 `_id`。
- schema 會驗證寫入欄位：未在 `columns` 定義的欄位會被拒絕（`_id` 除外）。
- 長字串超過 `blobThreshold` 會自動外置為 `blob` 檔案；讀取時預設回傳 `{"$blob":"..."}`，加 `resolveBlobs=true` 由引擎還原實際字串。

## 查詢操作符

| 操作符 | 說明 |
|---|---|
| `$eq` | 等於 |
| `$ne` | 不等於 |
| `$in` | 值在陣列中 |
| `$has` | **陣列欄位**是否包含指定值（target 可為單值或陣列，精確成員匹配） |
| `$gt` / `$gte` / `$lt` / `$lte` | 範圍比較（數值／字串） |

多個欄位條件是 AND；同一欄位多個操作符可組合，例如 `{"id":{"$gte":1,"$lt":10}}`。

## 系統端點

| 方法 | 路徑 | 說明 |
|---|---|---|
| GET | `/api/health` | 健康檢查、表清單、備份/寫隊列狀態 |
| GET | `/api/stats` | 文檔數、segments、cache、blob 統計 |
| GET | `/api/tables` | 所有表名 |
| GET | `/api/overview` | 每張表文檔數量 |
| GET | `/api/write-queue/stats`（或 `/api/write-queue`） | 寫隊列指標與配置 |
| POST | `/api/search/reindex` | 重建 Tantivy 全文索引 |
| POST | `/api/batch` | 原子批次操作 |
| POST | `/api/schema/ensure` | 建表、補列、設定 index/order/text 計畫 |
| GET/POST/DELETE | `/api/databases...` | 多資料庫管理（需 `--databases-dir`） |

## 1. Schema 遷移

`POST /api/schema/ensure`

```json
{
  "tables": [
    {
      "name": "articles",
      "columns": ["id", "title", "content", "status", "createdAt", "tags"],
      "unique": ["id"],
      "index": ["status"],
      "order": ["createdAt", "id"],
      "text": ["title", "content"]
    }
  ]
}
```

- `unique`：唯一約束欄位
- `index`：等值索引計畫
- `order`：排序／範圍／keyset 分頁有序索引計畫
- `text`：全文索引欄位（空表示不做全文索引）
- 重複呼叫是冪等的；已存在的表只補列與更新計畫。

## 2. 列表查詢

`GET /api/{table}`

| 參數 | 說明 |
|---|---|
| `query` | URL 編碼的 JSON 條件，如 `{"status":{"$eq":1}}` |
| `sortBy` | 排序列名（必須在 schema columns 中） |
| `order` | `asc`（預設）或 `desc` |
| `limit` | 每頁筆數，預設 50；`0` 表示不限量 |
| `offset` | 跳過筆數，預設 0 |
| `cursor` | keyset 游標（上一頁回傳的 `nextCursor`）；有 cursor 時 ignore offset |
| `fields` | 逗號分隔的投影欄位，減少傳輸量 |
| `resolveBlobs` | `true`/`1` 還原外置長字串，預設 `false` |

回應 `data`：

```json
{
  "total": 123,
  "items": [ { "_id": "a1", "...": "..." } ],
  "nextCursor": "{\"v\":\"2026-01-01 10:00\",\"id\":\"a1\"}"
}
```

- `total` 始終是符合條件的總數。
- 有 `sortBy` 時 `nextCursor` 可能為字串；最後一頁為 `null`。
- 範例：

```bash
curl -G http://127.0.0.1:8787/api/articles \
  --data-urlencode 'query={"status":{"$eq":1}}' \
  --data-urlencode 'sortBy=createdAt' \
  --data-urlencode 'order=desc' \
  --data-urlencode 'limit=20' \
  --data-urlencode 'fields=_id,id,title,status,createdAt'
```

## 3. 複雜查詢（POST）

`POST /api/{table}/query`

Body：

```json
{
  "query": { "status": { "$eq": 1 } },
  "sortBy": "createdAt",
  "order": "desc",
  "limit": 20,
  "offset": 0,
  "resolveBlobs": true
}
```

## 4. 全文檢索

`GET /api/{table}/search`

| 參數 | 說明 |
|---|---|
| `q` | 關鍵字（空白分隔多詞） |
| `columns` | 逗號分隔搜尋欄位；未指定時預設 `title,content`；需與 schema `text` 計畫配合 |
| `query` | 可選的結構化條件（先過濾再檢索） |
| `sortBy` / `order` / `limit` / `offset` / `cursor` / `fields` / `resolveBlobs` | 同列表查詢 |

```bash
curl -G http://127.0.0.1:8787/api/articles/search \
  --data-urlencode 'q=JSONLite' \
  --data-urlencode 'columns=title,content' \
  --data-urlencode 'query={"status":{"$eq":1}}' \
  --data-urlencode 'limit=10'
```

## 5. 計數與聚合

```bash
# 計數
curl -G http://127.0.0.1:8787/api/articles/count \
  --data-urlencode 'query={"status":{"$eq":1}}'

# 聚合：column / op / query
curl -G http://127.0.0.1:8787/api/articles/aggregate \
  --data-urlencode 'column=id' --data-urlencode 'op=count' \
  --data-urlencode 'query={"status":{"$eq":1}}'

# 分組聚合：groupBy / column / op / query
curl -G http://127.0.0.1:8787/api/articles/group \
  --data-urlencode 'groupBy=status' --data-urlencode 'column=id' --data-urlencode 'op=count'
```

支援 `op`：`sum / avg / min / max / count`。

## 6. CRUD

```bash
# 新增（201）
curl -X POST http://127.0.0.1:8787/api/articles \
  -H 'Content-Type: application/json' \
  -d '{"_id":"a1","id":1,"title":"Hello","content":"world","status":1,"createdAt":"2026-01-01 10:00","tags":["demo"]}'

# 讀取
curl http://127.0.0.1:8787/api/articles/a1?resolveBlobs=true

# 局部更新（只傳要改的欄位）
curl -X PATCH http://127.0.0.1:8787/api/articles/a1 \
  -H 'Content-Type: application/json' \
  -d '{"status":2}'

# 刪除
curl -X DELETE http://127.0.0.1:8787/api/articles/a1
```

## 7. 原子批次

`POST /api/batch`

```json
{
  "ops": [
    {"op": "insert", "table": "articles", "document": {"_id": "a2", "id": 2, "title": "New", "status": 1}},
    {"op": "update", "table": "articles", "id": "a1", "changes": {"status": 2}},
    {"op": "delete", "table": "articles", "id": "old-id"}
  ]
}
```

- 單次請求最多 500 個操作。
- 全部操作在同一個引擎事務提交；任何操作失敗（欄位不存在、重複唯一鍵、更新不存在記錄等）則全部不寫入。
- 成功回傳 `{ "count": N, "results": [...] }`。

## 8. 備份

需要配置 `backup.dir`（或 `--backup-dir`）：

| 方法 | 路徑 | 說明 |
|---|---|---|
| GET | `/api/backup/status` | 備份狀態、最近備份、錯誤 |
| GET | `/api/backup/list` | 備份列表 |
| POST | `/api/backup/run` | 立即執行一次備份，回傳備份記錄 |
| POST | `/api/backup/verify` | 還原最新備份到臨時目錄並執行 fsck；可傳 `{"name":"backup-..."}` 指定備份 |

```bash
curl -X POST http://127.0.0.1:8787/api/backup/run
curl -X POST http://127.0.0.1:8787/api/backup/verify
curl http://127.0.0.1:8787/api/backup/status
```

## 9. 多資料庫（可選）

啟動時加 `--databases-dir ./databases` 或配置文件 `server.databasesDir`。

```bash
# 列出資料庫（含 default）
curl http://127.0.0.1:8787/api/databases

# 建立新資料庫
curl -X POST http://127.0.0.1:8787/api/databases \
  -H 'Content-Type: application/json' -d '{"name":"cms"}'

# 操作指定資料庫：把 /api/{table}... 改成 /api/db/{name}/{table}...
curl -X POST http://127.0.0.1:8787/api/db/cms/api/schema/ensure \
  -H 'Content-Type: application/json' -d '{"tables":[{"name":"notes","columns":["id","text"],"unique":[]}]}'

curl http://127.0.0.1:8787/api/db/cms/api/notes

# 刪除資料庫（會刪除該資料夾！）
curl -X DELETE http://127.0.0.1:8787/api/databases/cms
```

`default` 是預設資料庫的保留名稱；`/api/db/default/...` 會映射到預設資料庫。
