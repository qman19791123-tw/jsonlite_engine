"""JSONLite Engine 零依賴 Python HTTP 客戶端範例（stdlib urllib）。

執行前先啟動引擎：
    jsonlite --config config.example.json --root ./data serve

執行：
    python examples/python_client.py
"""
from __future__ import annotations

import json
import os
import urllib.parse
import urllib.request

BASE = os.environ.get("JSONLITE_URL", "http://127.0.0.1:8787").rstrip("/")


def api(method: str, path: str, *, params: dict | None = None, body: dict | None = None) -> object:
    url = BASE + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        payload = json.loads(error.read().decode("utf-8", "replace"))
    if not payload.get("ok"):
        raise RuntimeError(payload.get("error") or "request failed")
    return payload.get("data")


def main() -> None:
    # 1. schema
    api("POST", "/api/schema/ensure", body={"tables": [{
        "name": "articles",
        "columns": ["id", "title", "content", "status", "tags"],
        "unique": ["id"],
        "index": ["status"],
        "order": ["id"],
        "text": ["title", "content"],
    }]})
    # 2. atomic batch insert
    api("POST", "/api/batch", body={"ops": [
        {"op": "insert", "table": "articles", "document": {"_id": "demo-1", "id": 1, "title": "Hello JSONLite", "content": "first document", "status": 1, "tags": ["demo", "json"]}},
        {"op": "insert", "table": "articles", "document": {"_id": "demo-2", "id": 2, "title": "Second", "content": "world", "status": 1, "tags": ["demo"]}},
    ]})
    # 3. query
    page = api("GET", "/api/articles", params={
        "query": json.dumps({"status": {"$eq": 1}}),
        "sortBy": "id", "order": "desc", "limit": 10,
        "fields": "_id,id,title,status,tags",
    })
    print("items:", page["items"])
    print("nextCursor:", page.get("nextCursor"))
    # 4. array $has
    tagged = api("GET", "/api/articles", params={"query": json.dumps({"tags": {"$has": "json"}})})
    print("tagged:", [item["_id"] for item in tagged["items"]])
    # 5. full-text search
    hits = api("GET", "/api/articles/search", params={"q": "JSONLite", "columns": "title,content", "limit": 5})
    print("search:", hits["total"])
    # 6. cleanup demo docs
    api("POST", "/api/batch", body={"ops": [
        {"op": "delete", "table": "articles", "id": "demo-1"},
        {"op": "delete", "table": "articles", "id": "demo-2"},
    ]})


if __name__ == "__main__":
    main()
