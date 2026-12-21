# 快速開始（Quick Start）

這份文件讓你在 5 分鐘內跑起 JSONLite Engine，完成建表、寫入、查詢、全文檢索與備份。

## 1. 取得程式

### 方式 A：下載 Release
從 GitHub Releases 下載對應平台壓縮包：

- Linux：`jsonlite-v0.2.0-x86_64-unknown-linux-gnu.tar.gz`
- Windows：`jsonlite-v0.2.0-x86_64-pc-windows-msvc.zip`

解壓後得到 `jsonlite`（Windows 為 `jsonlite.exe`）。

### 方式 B：自行編譯

```bash
git clone https://github.com/qman19791123-tw/jsonlite_engine.git
cd jsonlite_engine
cargo build --release
# 產物：target/release/jsonlite
```

需要 Rust 工具鏈（Windows 可用 MSVC，Linux 可用系統 gcc）。

## 2. 準備配置檔

複製範例：

```bash
cp config.example.json config.json
```

預設只監聽 `127.0.0.1:8787`，資料目錄由 `--root` 指定：

```bash
./jsonlite --config config.json --root ./data serve
```

看到 `jsonlite api listening on http://127.0.0.1:8787` 表示啟動成功。

健康檢查：

```bash
curl http://127.0.0.1:8787/api/health
```

回應格式固定為 `{"ok": true, "data": ...}`。

## 3. 建立表結構

引擎不內置任何業務表，schema 由應用層推送：

```bash
curl -X POST http://127.0.0.1:8787/api/schema/ensure \
  -H "Content-Type: application/json" \
  -d '{
    "tables": [{
      "name": "articles",
      "columns": ["id", "title", "content", "status", "createdAt", "tags"],
      "unique": ["id"],
      "index": ["status"],
      "order": ["createdAt", "id"],
      "text": ["title", "content"]
    }]
  }'
```

- `index`：等值索引欄位
- `order`：排序／範圍／keyset 分頁使用的有序索引欄位
- `text`：全文檢索（Tantivy）索引欄位

## 4. 寫入與查詢

新增一筆（沒有 `_id` 時自動產生 UUID）：

```bash
curl -X POST http://127.0.0.1:8787/api/articles \
  -H "Content-Type: application/json" \
  -d '{"_id":"a1","id":1,"title":"Hello JSONLite","content":"第一個文件","status":1,"createdAt":"2026-01-01 10:00","tags":["demo","json"]}'
```

讀取：

```bash
curl http://127.0.0.1:8787/api/articles/a1
```

列表與條件查詢：

```bash
# status = 1，依 createdAt 倒序，只取前 10 筆
curl -G http://127.0.0.1:8787/api/articles \
  --data-urlencode 'query={"status":{"$eq":1}}' \
  --data-urlencode 'sortBy=createdAt' \
  --data-urlencode 'order=desc' \
  --data-urlencode 'limit=10'

# 陣列欄位包含指定值（精確成員匹配）
curl -G http://127.0.0.1:8787/api/articles \
  --data-urlencode 'query={"tags":{"$has":"demo"}}'

# 範圍查詢
curl -G http://127.0.0.1:8787/api/articles \
  --data-urlencode 'query={"id":{"$gte":1,"$lt":100}}'
```

全文檢索：

```bash
curl -G http://127.0.0.1:8787/api/articles/search \
  --data-urlencode 'q=JSONLite' \
  --data-urlencode 'columns=title,content' \
  --data-urlencode 'limit=10'
```

## 5. 原子批次

多個寫入可以用 `POST /api/batch` 一次提交；任何一筆驗證失敗全部回滾：

```bash
curl -X POST http://127.0.0.1:8787/api/batch \
  -H "Content-Type: application/json" \
  -d '{
    "ops": [
      {"op":"insert","table":"articles","document":{"_id":"a2","id":2,"title":"Batch 1","status":1}},
      {"op":"update","table":"articles","id":"a1","changes":{"status":1}}
    ]
  }'
```

## 6. 備份

啟用方式：配置檔 `backup.dir` 設定備份目錄（或啟動加 `--backup-dir`）。

```bash
# 立即備份
curl -X POST http://127.0.0.1:8787/api/backup/run

# 立即驗證最新備份（還原到臨時目錄 + fsck）
curl -X POST http://127.0.0.1:8787/api/backup/verify
```

## 7. 用 Python 呼叫

Rust 引擎的 HTTP API 可直接由 Python 使用；範例見 [examples/python_client.py](../examples/python_client.py)。

```python
import requests

BASE = "http://127.0.0.1:8787"
r = requests.get(BASE + "/api/articles", params={"sortBy": "createdAt", "order": "desc", "limit": 5})
print(r.json()["data"]["items"])
```

## 下一步

- [CLI 使用](CLI.md)
- [HTTP API 完整參考](HTTP_API.md)
- [配置檔參考](CONFIG.md)
- [部署](DEPLOYMENT.md)
- [維運與備份](OPERATIONS.md)
- [Python 使用](PYTHON_CLIENT.md)
- [架構](ARCHITECTURE.md)
