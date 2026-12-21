# 部署指南

## 目錄建議

```text
/opt/jsonlite/
  jsonlite                 # 執行檔
  config.json              # 配置文件
/var/lib/jsonlite/data/    # 資料目錄（--root）
/var/backups/jsonlite/     # 備份目錄（backup.dir）
```

Windows 同理，例如 `C:\jsonlite\jsonlite.exe`、`C:\jsonlite\data`、`C:\jsonlite\backups`。

## 配置文件

複製 `config.example.json`，至少修改：

```json
{
  "storage": { "cacheBytes": 134217728, "memtableBytes": 16777216, "syncWrites": true },
  "backup": { "dir": "/var/backups/jsonlite", "intervalSecs": 300, "keep": 7 },
  "server": { "http": "127.0.0.1:8787" }
}
```

## systemd（Linux 範例）

`/etc/systemd/system/jsonlite.service`：

```ini
[Unit]
Description=JSONLite Engine
After=network.target

[Service]
Type=simple
WorkingDirectory=/opt/jsonlite
Environment=JSONLITE_CONFIG=/opt/jsonlite/config.json
ExecStart=/opt/jsonlite/jsonlite --config /opt/jsonlite/config.json --root /var/lib/jsonlite/data serve
Restart=always
RestartSec=2
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
```

```bash
systemctl daemon-reload
systemctl enable --now jsonlite
systemctl status jsonlite
```

> 不要讓兩個引擎進程使用同一個資料目錄；引擎用 `.lock` 阻止並發開啟，第二個進程會報錯。

## Windows 啟動

```bat
cd /d C:\jsonlite
jsonlite.exe --config config.json --root data serve
```

可用工作排程器或 NSSM 註冊為服務。

## 反向代理（Nginx 範例）

```nginx
server {
    listen 80;
    server_name db.example.com;

    location / {
        proxy_pass http://127.0.0.1:8787;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_read_timeout 120s;
    }
}
```

- 引擎本身沒有認證；對外必須由 Nginx / 應用層加認證、HTTPS 與限流。
- 若前端／API 回應大，可啟用 gzip 與 HTTP/2。

## 備份

- 引擎內建定時備份（`backup.dir` + `intervalSecs`）與保留策略。
- 建議定期執行 `POST /api/backup/verify` 做還原 + fsck 驗證。
- 離線備份／還原：

```bash
systemctl stop jsonlite
jsonlite --root /var/lib/jsonlite/data backup --to /var/backups/jsonlite/manual-001
jsonlite restore /var/backups/jsonlite/manual-001 --to /var/lib/jsonlite/data-restored
jsonlite --root /var/lib/jsonlite/data-restored fsck
```

## 健康檢查

```bash
curl -fsS http://127.0.0.1:8787/api/health
curl -fsS http://127.0.0.1:8787/api/stats
```

建議監控 `/api/write-queue/stats` 的 `rejectedFull`、`rejectedBytes`、`timeouts` 與備份 `lastError`。

## 多資料庫

啟動加 `--databases-dir /var/lib/jsonlite/databases`，即可透過 `/api/databases` 建立多個獨立資料庫；每個資料庫有自己的目錄與 WAL。詳見 [HTTP_API.md](HTTP_API.md#9-多資料庫可選)。
