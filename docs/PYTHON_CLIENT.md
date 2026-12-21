# Python 使用方式

Python 版 jsonlite 引擎已於 v0.2.0 下架；Python 應用請透過 HTTP API 使用 Rust 版引擎。

## 最小範例（requests）

```python
import requests

BASE = "http://127.0.0.1:8787"

def api(method, path, **kwargs):
    r = requests.request(method, BASE + path, timeout=30, **kwargs)
    r.raise_for_status()
    payload = r.json()
    if not payload.get("ok"):
        raise RuntimeError(payload.get("error") or "request failed")
    return payload.get("data")

# 建立 schema
api("POST", "/api/schema/ensure", json={"tables": [{
    "name": "articles",
    "columns": ["id", "title", "content", "status", "tags"],
    "unique": ["id"],
    "index": ["status"],
    "order": ["id"],
    "text": ["title", "content"],
}]})

# 新增 / 更新
api("POST", "/api/articles", json={
    "_id": "a1", "id": 1, "title": "Hello", "content": "world", "status": 1, "tags": ["demo"]
})
api("PATCH", "/api/articles/a1", json={"status": 2})

# 列表查詢
data = api("GET", "/api/articles", params={
    "query": '{"status":{"$eq":2}}',
    "sortBy": "id",
    "order": "desc",
    "limit": 10,
    "fields": "_id,id,title,status",
})
print(data["items"], data["nextCursor"])

# keyset 下一頁
if data.get("nextCursor"):
    nxt = api("GET", "/api/articles", params={
        "sortBy": "id", "order": "desc", "limit": 10, "cursor": data["nextCursor"]
    })

# 全文檢索
hits = api("GET", "/api/articles/search", params={"q": "Hello", "columns": "title,content", "limit": 5})

# 原子批次
api("POST", "/api/batch", json={"ops": [
    {"op": "insert", "table": "articles", "document": {"_id": "a2", "id": 2, "title": "B", "status": 1}},
    {"op": "update", "table": "articles", "id": "a1", "changes": {"status": 1}},
]})
```

## 設計注意

- 所有請求回應是 `{"ok": true, "data": ...}`；HTTP 狀態碼非 2xx 或 `ok=false` 都要處理錯誤。
- `query` 參數需 JSON 字串；用 `params={"query": json.dumps(...)}` 會自動 URL 編碼。
- 引擎沒有認證，若跨主機使用請由應用層做驗證與 HTTPS。
- 多執行緒／多進程都可以共用同一個 HTTP 引擎服務；不要讓多個 Python 進程直接寫同一個資料目錄。

## 遷移自舊 Python 引擎

- 舊 `jsonlite_engine` / `jsonlite_engine_rs` 的資料目錄格式相容；用 Rust `jsonlite --root <舊資料目錄> serve` 開啟即可。
- 舊 Python 程式若直接 import `jsonlite_engine`，需改為呼叫 HTTP API（或使用完整範例 `examples/python_client.py` 作為起點）。
- 舊版 Python 引擎源碼仍可從 GitHub tag `v0.1.0-python` 取得，但不再維護。
