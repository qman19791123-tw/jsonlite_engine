# JSONLite Engine（Rust）

> **重要公告：Python 版 `jsonlite_engine` 已正式下架**
>
> 本倉庫自 `v0.2.0` 起只維護 Rust 版 `jsonlite` 引擎，Python 引擎、`forum_app`、`library_app`、`db_manager` 等 Python 版本與示範應用已從 `main` 移除，不再提供功能或安全更新。
> 舊版仍可從 Git 歷史 / `v0.1.0` tag 取得；Python 應用請改用 HTTP API 呼叫 Rust 引擎。

## 特性

- 通用 JSON 文檔資料庫：JSONB 文檔 + WAL + Segment
- 單 writer 有界寫隊列 + group commit、背壓與超時保護
- 原子批次事務 `POST /api/batch`（insert / update / delete，失敗全回滾）
- 二級索引：等值索引 + `BTreeMap` 有序索引（排序 / 範圍 / keyset 分頁）
- Tantivy 全文檢索（二進位索引，FTS 目錄不寫 JSON）
- 聚合 / 分組聚合 / 接受投影欄位
- 在線備份（不可變 segment/blob 硬連結）+ 還原 fsck 驗證
- 配置文件驅動：`--config config.json` 或 `JSONLITE_CONFIG`（改配置只需重啟）
- 通用邊界：引擎不內置任何業務表名、欄位名、檢索欄位或種子資料；schema 由應用層透過 `POST /api/schema/ensure` 推送


## 文檔

- [快速開始](docs/QUICKSTART.md)
- [CLI 使用](docs/CLI.md)
- [HTTP API 參考](docs/HTTP_API.md)
- [配置文件](docs/CONFIG.md)
- [部署指南](docs/DEPLOYMENT.md)
- [維運與備份](docs/OPERATIONS.md)
- [Python 使用](docs/PYTHON_CLIENT.md)
- [架構概覽](docs/ARCHITECTURE.md)
- [範例程式](examples/python_client.py) / [curl 快速範例](examples/curl_quickstart.sh)

## 建置

```bash
cargo build --release
# 產物：target/release/jsonlite (Windows: jsonlite.exe)
```

## 啟動

```bash
./target/release/jsonlite --config config.example.json --root ./data serve
```

預設監聽 `127.0.0.1:8787`。本地 CLI 命令：`tables` / `get` / `put` / `find` / `count` / `aggregate` / `group` / `fsck` / `repair` / `backup` / `restore`。

## HTTP API 摘要

| 端點 | 用途 |
|---|---|
| `POST /api/schema/ensure` | 建表、補列、設定 index / order / text 計畫 |
| `GET /api/{table}` | 查詢列表（query / sortBy / order / limit / offset / cursor / fields / resolveBlobs），回傳 `total/items/nextCursor` |
| `GET /api/{table}/search` | 全文檢索（q / columns / query / 排序 / 分頁 / cursor / fields） |
| `GET /api/{table}/count` | 條件計數 |
| `GET /api/{table}/aggregate` | 聚合（sum / avg / min / max / count） |
| `GET /api/{table}/group` | 分組聚合 |
| `GET /api/{table}/schema` | 表結構 |
| `POST /api/{table}` / `PATCH /api/{table}/{id}` / `DELETE /api/{table}/{id}` | 寫入 / 更新 / 刪除 |
| `POST /api/batch` | 原子批次操作 |
| `GET /api/stats` / `GET /api/write-queue/stats` | 引擎與寫隊列統計 |
| `GET /api/backup/status` / `POST /api/backup/run` / `POST /api/backup/verify` | 備份與還原驗證 |

查詢操作符：`$eq / $ne / $in / $has / $gt / $gte / $lt / $lte`。其中 `$has` 只用於陣列欄位精確成員匹配。

## 配置

參考 `config.example.json`；所有欄位與覆蓋順序（CLI > 環境變數 > 配置文件 > 預設）見 `config/README` 或範例註解。

## Python 使用者

Python 版引擎已下架。若原有 Python 業務使用 jsonlite，建議：

1. 使用 Rust `jsonlite` 獨立服務，Python 透過 HTTP（requests / httpx）呼叫 `/api/*`
2. 舊資料目錄可由 Rust 引擎直接開啟（Segment / WAL / Manifest 相容）
3. 需要舊 Python 程式碼可 checkout `v0.1.0` tag（不再維護）

## 授權

Apache License 2.0，見 `LICENSE`、`NOTICE`、`THIRD_PARTY_NOTICES.md`。商標與品牌名稱不隨程式碼授權。

## 貢獻

見 `CONTRIBUTING.md`、`SECURITY.md`。歡迎提交 issue / PR（先開 issue 討論方向）。
