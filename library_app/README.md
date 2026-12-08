# 雲谷圖書館 / YunGu Library

輕量圖書館管理範例，使用 Python 標準庫 + JSONLite Engine。  
A lightweight library management demo using the Python standard library and JSONLite Engine.

---

## 繁體中文

### 啟動

```powershell
python library_app\server.py
```

開啟：

```text
http://127.0.0.1:8080
```

預設管理員：

```text
admin / admin123
```

### 網路存取

預設只監聽本機。若要讓區域網路其他電腦連入：

```powershell
python library_app\server.py --host 0.0.0.0 --port 8080
```

啟動訊息會列出可用位址，例如：

```text
http://192.168.1.10:8080
http://127.0.0.1:8080
```

也可以設定 `LIBRARY_HOST=0.0.0.0`。

> 圖書館目前沒有 TLS；預設管理員密碼只適合本機或受信任內網。  
> 若要對外提供服務，請放在反向代理之後，並先修改預設密碼。

### 命令列參數

| 參數 | 說明 | 環境變數 |
|---|---|---|
| `--host` | 監聽位址 | `LIBRARY_HOST` |
| `--port` | 監聽埠 | `LIBRARY_PORT` |
| `--db` | 本地資料目錄 | `LIBRARY_DB` |
| `--remote` | 遠端 Service `host:port` | `LIBRARY_REMOTE` |

### 連接 Service

```powershell
python -m jsonlite_engine.engine.cli serve database\library_web --port 7001
```

```powershell
python library_app\server.py --remote 127.0.0.1:7001
```

等同於：

```powershell
$env:LIBRARY_REMOTE = "127.0.0.1:7001"
python library_app\server.py
```

設定遠端 Service 後，圖書館不再直接開啟資料目錄，所有讀寫都經由 Service。

若 Service 在另一台機器，例如 `192.168.1.10`：

```powershell
jdb serve database\library_web --host 0.0.0.0 --port 7001
python library_app\server.py --remote 192.168.1.10:7001
```

`jdb serve` 預設只監聽 `127.0.0.1`；跨機器使用時必須加 `--host 0.0.0.0`。Service 沒有資料庫級鑑權與 TLS，請只在受信任內網使用。

### 功能

- 圖書搜尋、新增、刪除
- 分類與作者管理
- 讀者新增、搜尋、刪除
- 借用、歸還、預約
- 未歸還圖書與有效預約的刪除保護
- 使用者/管理員登入
- JSONB + WAL 持久化

### 資料目錄

```text
database/library_web/
  manifest.json
  segments/
  wal/
  blobs/
  indexes/
```

首次開啟舊版資料目錄時會自動遷移，舊目錄保留作為備份。

### 主要介面

| 方法 | 路徑 | 說明 |
|---|---|---|
| GET | `/api/books` | 圖書列表 |
| POST | `/api/books` | 新增圖書 |
| GET | `/api/books/{id}` | 圖書詳情 |
| DELETE | `/api/books/{id}` | 刪除圖書 |
| GET | `/api/categories` | 分類 |
| GET | `/api/authors` | 作者 |
| GET | `/api/members` | 讀者 |
| POST | `/api/members` | 新增讀者 |
| DELETE | `/api/members/{id}` | 刪除讀者 |
| GET | `/api/loans` | 借閱記錄 |
| POST | `/api/loans` | 借書 |
| POST | `/api/loans/{id}/return` | 還書 |
| POST | `/api/reservations` | 預約 |
| POST | `/api/login` | 使用者登入 |

### 注意

- 單程序資料庫；同一資料目錄只允許一個寫入程序。
- Service 執行時，本地 CLI 與管理工具請使用 `--remote`。
- Service 預設只監聽 `127.0.0.1`，沒有資料庫級鑑權。

---

## English

### Run

```powershell
python library_app\server.py
```

Open:

```text
http://127.0.0.1:8080
```

Default admin:

```text
admin / admin123
```

### Network Access

By default the library listens on localhost only. To allow other machines on the same LAN:

```powershell
python library_app\server.py --host 0.0.0.0 --port 8080
```

The startup message lists the available URLs, for example:

```text
http://192.168.1.10:8080
http://127.0.0.1:8080
```

You can also set `LIBRARY_HOST=0.0.0.0`.

> The library does not provide TLS. The default admin password is only suitable for local or trusted-LAN use.  
> For public access, place it behind a reverse proxy and change the default password first.

### Command-Line Options

| Option | Description | Environment variable |
|---|---|---|
| `--host` | Listen address | `LIBRARY_HOST` |
| `--port` | Listen port | `LIBRARY_PORT` |
| `--db` | Local data directory | `LIBRARY_DB` |
| `--remote` | Remote service `host:port` | `LIBRARY_REMOTE` |

### Remote Service Mode

```powershell
python -m jsonlite_engine.engine.cli serve database\library_web --port 7001
```

```powershell
python library_app\server.py --remote 127.0.0.1:7001
```

Equivalent to:

```powershell
$env:LIBRARY_REMOTE = "127.0.0.1:7001"
python library_app\server.py
```

With a remote service, the library does not open the data directory directly; all reads and writes go through the service.

If the service runs on another machine, for example `192.168.1.10`:

```powershell
jdb serve database\library_web --host 0.0.0.0 --port 7001
python library_app\server.py --remote 192.168.1.10:7001
```

`jdb serve` listens on `127.0.0.1` by default; add `--host 0.0.0.0` for cross-machine access. The service has no database-level authentication or TLS, so use it only on a trusted LAN.

### Features

- Book search, create, and delete
- Category and author management
- Member create, search, and delete
- Borrow, return, and reserve
- Delete protection for active loans and reservations
- User/admin login
- JSONB + WAL persistence

### Data Layout

```text
database/library_web/
  manifest.json
  segments/
  wal/
  blobs/
  indexes/
```

Opening a legacy data directory automatically migrates it; the old directory is retained as a backup.

### Main Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/api/books` | Book list |
| POST | `/api/books` | Create book |
| GET | `/api/books/{id}` | Book detail |
| DELETE | `/api/books/{id}` | Delete book |
| GET | `/api/categories` | Categories |
| GET | `/api/authors` | Authors |
| GET | `/api/members` | Members |
| POST | `/api/members` | Create member |
| DELETE | `/api/members/{id}` | Delete member |
| GET | `/api/loans` | Loans |
| POST | `/api/loans` | Borrow book |
| POST | `/api/loans/{id}/return` | Return book |
| POST | `/api/reservations` | Reserve book |
| POST | `/api/login` | User login |

### Notes

- Single-process database; only one writer may open a data directory.
- While the service is running, use `--remote` for local CLI and admin tools.
- The service binds to `127.0.0.1` by default and has no database-level authentication.
