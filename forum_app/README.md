# 雲谷論壇 / YunGu Forum

輕量論壇範例，使用 Python 標準庫 + JSONLite Engine。  
A lightweight forum demo built with the Python standard library and JSONLite Engine.

---

## 繁體中文

### 啟動

```powershell
cd D:\code\test\aa123
python forum_app\server.py
```

開啟：

```text
http://127.0.0.1:8090
```

預設帳號：

| 角色 | 使用者名稱 | 密碼 |
|---|---|---|
| 管理員 | `admin` | `admin123` |
| 示範使用者 | `demo` | `demo123` |

### 網路存取

預設只監聽本機。若要讓同一區域網路的其他電腦連入：

```powershell
python forum_app\server.py --host 0.0.0.0 --port 8090
```

啟動訊息會列出可用位址，例如：

```text
http://192.168.1.10:8090
http://127.0.0.1:8090
```

也可以使用環境變數 `FORUM_HOST=0.0.0.0`。

> 論壇目前沒有 TLS；預設管理員密碼只適合本機或受信任內網。  
> 若要對外提供服務，請放在反向代理之後，並先修改預設密碼。

### 命令列參數

| 參數 | 說明 | 環境變數 |
|---|---|---|
| `--host` | 監聽位址 | `FORUM_HOST` |
| `--port` | 監聽埠 | `FORUM_PORT` |
| `--db` | 本地資料目錄 | `FORUM_DB` |
| `--remote` | 遠端 Service `host:port` | `FORUM_REMOTE` |

### 連接 Service

先啟動 JSONLite Service：

```powershell
python -m jsonlite_engine.engine.cli serve database\forum --port 7000
```

再啟動論壇：

```powershell
python forum_app\server.py --remote 127.0.0.1:7000
```

等同於：

```powershell
$env:FORUM_REMOTE = "127.0.0.1:7000"
python forum_app\server.py
```

設定遠端 Service 後，論壇不再直接開啟資料目錄，所有讀寫都經由 Service。程序鎖由 Service 持有。

若 Service 在另一台機器，例如 `192.168.1.10`：

```powershell
jdb serve database\forum --host 0.0.0.0 --port 7000
python forum_app\server.py --remote 192.168.1.10:7000
```

`jdb serve` 預設只監聽 `127.0.0.1`；跨機器使用時必須加 `--host 0.0.0.0`。Service 沒有資料庫級鑑權與 TLS，請只在受信任內網使用。

### 功能

- 註冊、登入、登出、PBKDF2 加鹽密碼、HttpOnly 工作階段
- 版塊瀏覽、版塊貼文數、管理員建立/刪除空版塊
- 發文、編輯、刪除、搜尋、分頁
- 最新 / 熱門 / 活躍排序
- 回覆、樓層、作者/帖主/管理員刪除
- 每人每帖一次點讚
- 個人主頁、簡介、發文/回覆統計
- 帳號設定、修改密碼
- 管理後台：站點統計、版塊管理、使用者停用/恢復、管理員任免
- 置頂、鎖帖
- 純文字正文與 HTML 轉義

### 目錄

```text
forum_app/
  server.py
  static/
    index.html
    style.css
    app.js
  README.md

database/forum/
  manifest.json
  segments/
  wal/
  blobs/
  indexes/
```

### API

| 方法 | 路徑 | 說明 |
|---|---|---|
| GET | `/api/me` | 目前使用者 |
| POST | `/api/register` | 註冊並登入 |
| POST | `/api/login` / `/api/logout` | 登入 / 登出 |
| GET | `/api/stats` | 站點統計 |
| GET | `/api/categories` | 版塊列表 |
| POST | `/api/categories` | 建立版塊（管理員） |
| DELETE | `/api/categories/{id}` | 刪除空版塊（管理員） |
| GET | `/api/posts` | 貼文列表：`category`、`author`、`q`、`sort`、`page`、`size` |
| POST | `/api/posts` | 發文 |
| GET | `/api/posts/{id}` | 貼文詳情 |
| PUT | `/api/posts/{id}` | 編輯（作者/管理員） |
| DELETE | `/api/posts/{id}` | 刪除（作者/管理員） |
| POST | `/api/posts/{id}/pin` / `lock` | 置頂 / 鎖帖（管理員） |
| POST | `/api/posts/{id}/like` | 點讚 / 取消 |
| GET | `/api/posts/{id}/replies` | 回覆列表 |
| POST | `/api/posts/{id}/replies` | 發表回覆 |
| DELETE | `/api/replies/{id}` | 刪除回覆 |
| GET | `/api/users/{id}` | 使用者主頁 |
| PUT | `/api/me` | 修改暱稱/簡介 |
| POST | `/api/me/password` | 修改密碼 |
| GET | `/api/admin/users` | 使用者列表（管理員） |
| POST | `/api/admin/users/{id}/status` | 停用/恢復（管理員） |
| POST | `/api/admin/users/{id}/role` | 管理員任免（管理員） |

寫入操作使用 JSON 請求體；錯誤回傳 `{"error": "..."}` 與對應狀態碼。

### 實作說明

- 已切換到 `jsonlite_engine`：JSONB、WAL、崩潰恢復、MVCC、按需載入。
- 長正文/長回覆超過 150 字元時寫入 `blobs/<table>/*.blob`。
- 列表頁使用 `excerpt`，詳情才讀取 blob 原文。
- 索引快照保存於 `indexes/*.pkl.gz`，重啟直接載入。
- 超長正文使用自研分片全文索引，不使用 SQLite。
- 舊版資料庫首次開啟會自動遷移，舊目錄保留。
- 10 萬級資料已驗證；列表/分頁/排序/搜尋約 0.05–0.2 秒。

### 注意

- 單程序資料庫；同一資料目錄只允許一個寫入程序。
- Service 執行時，`db_manager` 與本地 CLI 請改用 `--remote`。
- 搜尋索引涵蓋標題、摘要與短正文；超長 blob 正文由獨立全文索引處理。
- 不支援 Markdown，正文以純文字顯示。

---

## English

### Run

```powershell
cd D:\code\test\aa123
python forum_app\server.py
```

Open:

```text
http://127.0.0.1:8090
```

Default accounts:

| Role | Username | Password |
|---|---|---|
| Admin | `admin` | `admin123` |
| Demo user | `demo` | `demo123` |

### Network Access

By default the forum listens on localhost only. To allow other machines on the same LAN:

```powershell
python forum_app\server.py --host 0.0.0.0 --port 8090
```

The startup message lists the available URLs, for example:

```text
http://192.168.1.10:8090
http://127.0.0.1:8090
```

You can also set `FORUM_HOST=0.0.0.0`.

> The forum does not provide TLS. The default admin password is only suitable for local or trusted-LAN use.  
> For public access, place it behind a reverse proxy and change the default password first.

### Command-Line Options

| Option | Description | Environment variable |
|---|---|---|
| `--host` | Listen address | `FORUM_HOST` |
| `--port` | Listen port | `FORUM_PORT` |
| `--db` | Local data directory | `FORUM_DB` |
| `--remote` | Remote service `host:port` | `FORUM_REMOTE` |

### Remote Service Mode

Start the JSONLite service:

```powershell
python -m jsonlite_engine.engine.cli serve database\forum --port 7000
```

Start the forum:

```powershell
python forum_app\server.py --remote 127.0.0.1:7000
```

Equivalent to:

```powershell
$env:FORUM_REMOTE = "127.0.0.1:7000"
python forum_app\server.py
```

With a remote service, the forum does not open the data directory directly; all reads and writes go through the service, which owns the process lock.

If the service runs on another machine, for example `192.168.1.10`:

```powershell
jdb serve database\forum --host 0.0.0.0 --port 7000
python forum_app\server.py --remote 192.168.1.10:7000
```

`jdb serve` listens on `127.0.0.1` by default; add `--host 0.0.0.0` for cross-machine access. The service has no database-level authentication or TLS, so use it only on a trusted LAN.

### Features

- Registration, login, logout, PBKDF2 salted passwords, HttpOnly sessions
- Category browsing and counts; admin create/delete empty categories
- Create, edit, delete, search, and paginate posts
- Latest / hot / active sorting
- Replies, floors, author/owner/admin deletion
- One like per user per post
- Profile page, bio, post/reply counts
- Account settings and password change
- Admin dashboard: stats, categories, user disable/enable, admin roles
- Pin and lock posts
- Plain-text content with HTML escaping

### Data Layout

```text
forum_app/
  server.py
  static/
    index.html
    style.css
    app.js
  README.md

database/forum/
  manifest.json
  segments/
  wal/
  blobs/
  indexes/
```

### API

| Method | Path | Description |
|---|---|---|
| GET | `/api/me` | Current user |
| POST | `/api/register` | Register and log in |
| POST | `/api/login` / `/api/logout` | Login / logout |
| GET | `/api/stats` | Site statistics |
| GET | `/api/categories` | Categories |
| POST | `/api/categories` | Create category (admin) |
| DELETE | `/api/categories/{id}` | Delete empty category (admin) |
| GET | `/api/posts` | Post list: `category`, `author`, `q`, `sort`, `page`, `size` |
| POST | `/api/posts` | Create post |
| GET | `/api/posts/{id}` | Post detail |
| PUT | `/api/posts/{id}` | Edit post (author/admin) |
| DELETE | `/api/posts/{id}` | Delete post (author/admin) |
| POST | `/api/posts/{id}/pin` / `lock` | Pin / lock (admin) |
| POST | `/api/posts/{id}/like` | Like / unlike |
| GET | `/api/posts/{id}/replies` | Reply list |
| POST | `/api/posts/{id}/replies` | Create reply |
| DELETE | `/api/replies/{id}` | Delete reply |
| GET | `/api/users/{id}` | User profile |
| PUT | `/api/me` | Update display name/bio |
| POST | `/api/me/password` | Change password |
| GET | `/api/admin/users` | User list (admin) |
| POST | `/api/admin/users/{id}/status` | Disable/enable user (admin) |
| POST | `/api/admin/users/{id}/role` | Change admin role (admin) |

Write operations use JSON request bodies. Errors return `{"error": "..."}` with an appropriate status code.

### Implementation Notes

- Uses `jsonlite_engine`: JSONB, WAL, crash recovery, MVCC, lazy loading.
- Long post/reply content above 150 characters is stored as `blobs/<table>/*.blob`.
- Lists use `excerpt`; full blob content is read only for detail views.
- Index snapshots are stored in `indexes/*.pkl.gz` and loaded at startup.
- Long text uses a custom sharded full-text index, not SQLite.
- Legacy databases migrate automatically on first open; old directories are retained.
- 100k-scale data has been validated; list/pagination/sort/search are typically 0.05–0.2 seconds.

### Notes

- The database is single-process; only one writer may open a data directory.
- While the service is running, use `--remote` for `db_manager` and the local CLI.
- Search covers titles, excerpts, and short inline content; long blob content has its own index.
- Markdown is not supported; content is displayed as plain text.
