import argparse
import hashlib
import hmac
import json
import mimetypes
import os
import socket
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
ROOT = Path(__file__).resolve().parent.parent
# sys.path.insert(0, str(ROOT))

from jsonlite_engine.library_demo import LibraryService

STATIC_DIR = Path(__file__).resolve().parent / "static"
DEFAULT_DB = str(ROOT / "database" / "library_web")
library = None


def seed_library() -> None:
    if library.db.find("books"):
        return

    category = library.add_category("计算机科学", "编程、算法和系统")
    author = library.add_author("张三", "中国")
    author2 = library.add_author("Robert C. Martin", "美国")

    library.add_book(
        "978-0000000001",
        "Python 数据库实践",
        author["_id"],
        category["_id"],
        "示例出版社",
        68.0,
        3,
    )
    library.add_book(
        "978-0000000002",
        "Clean Code 中文版",
        author2["_id"],
        category["_id"],
        "人民邮电出版社",
        89.0,
        2,
    )
    library.add_member("M-0001", "李四", "13800000000", "lisi@example.com")


def seed_admin() -> None:
    if not library.db.find("users", {"username": "admin"}):
        library.db.insert(
            "users",
            {
                "username": "admin",
                "password_hash": hashlib.sha256("admin123".encode("utf-8")).hexdigest(),
                "role": "administrator",
                "member_id": "",
                "status": "active",
            },
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="云谷图书馆 / YunGu Library")
    parser.add_argument(
        "--host",
        default=os.environ.get("LIBRARY_HOST", "127.0.0.1"),
        help="监听地址；局域网访问用 0.0.0.0（默认 LIBRARY_HOST 或 127.0.0.1）",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("LIBRARY_PORT", "8080")),
        help="监听端口（默认 LIBRARY_PORT 或 8080）",
    )
    parser.add_argument(
        "--db",
        default=os.environ.get("LIBRARY_DB", ""),
        help="本地数据目录（默认 LIBRARY_DB 或 database/library_web）",
    )
    parser.add_argument(
        "--remote",
        default=os.environ.get("LIBRARY_REMOTE", ""),
        help="连接 JSONLite Service，例如 127.0.0.1:7001（默认 LIBRARY_REMOTE）",
    )
    return parser.parse_args()


def access_urls(host: str, port: int) -> list[str]:
    if host in ("0.0.0.0", "::"):
        try:
            _, _, addresses = socket.gethostbyname_ex(socket.gethostname())
        except OSError:
            addresses = []
        urls = [f"http://{address}:{port}" for address in addresses if address != "127.0.0.1"]
        urls.append(f"http://127.0.0.1:{port}")
        return urls
    return [f"http://{host}:{port}"]


class LibraryHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def handle_error(self, request, client_address):
        error = sys.exc_info()[1]
        if isinstance(error, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
            return
        super().handle_error(request, client_address)


class LibraryHandler(BaseHTTPRequestHandler):
    server_version = "LibraryServer/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args) -> None:
        print(f"[{self.log_date_time_string()}] {format % args}")

    def send_json(self, status: int, data) -> None:
        body = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        if path.startswith("/api/"):
            self.handle_api_get(path, parse_qs(parsed.query))
            return

        if path == "/":
            path = "/index.html"

        file_path = (STATIC_DIR / path.lstrip("/")).resolve()
        if STATIC_DIR not in file_path.parents and file_path != STATIC_DIR:
            self.send_error(403)
            return

        if not file_path.is_file():
            self.send_error(404)
            return

        content = file_path.read_bytes()
        content_type = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
        self.send_response(200)
        self.send_header(
            "Content-Type",
            f"{content_type}; charset=utf-8" if content_type.startswith("text/") else content_type,
        )
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def handle_api_get(self, path: str, query: dict) -> None:
        try:
            if path == "/api/books":
                title = query.get("title", [""])[0].strip()
                records = library.db.find("books")
                if title:
                    records = [
                        record for record in records if title.lower() in record.get("title", "").lower()
                    ]
                self.add_related_names(records)
                self.send_json(200, {"items": records, "total": len(records)})
                return

            if path.startswith("/api/books/"):
                record_id = path.rsplit("/", 1)[-1]
                record = library.db.get("books", record_id)
                if record is None:
                    self.send_json(404, {"error": "图书不存在"})
                    return
                self.add_related_names([record])
                self.send_json(200, record)
                return

            for table in ("categories", "authors", "members", "loans", "reservations"):
                if path == f"/api/{table}":
                    self.send_json(
                        200,
                        {
                            "items": library.db.find(table),
                            "total": len(library.db.find(table)),
                        },
                    )
                    return

            self.send_json(404, {"error": "接口不存在"})
        except Exception as error:
            self.send_json(500, {"error": str(error)})

    def add_related_names(self, records: list) -> None:
        for record in records:
            author = library.db.get("authors", record.get("author_id", ""))
            category = library.db.get("categories", record.get("category_id", ""))
            record["author_name"] = author.get("name", "") if author else ""
            record["category_name"] = category.get("name", "") if category else ""

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        try:
            body = self.read_json()

            if path == "/api/books":
                category = self.ensure_category(body["category_name"])
                author = self.ensure_author(body["author_name"])
                record = library.add_book(
                    body["isbn"],
                    body["title"],
                    author["_id"],
                    category["_id"],
                    body.get("publisher", ""),
                    float(body.get("price", 0)),
                    int(body.get("copies", 1)),
                )
                self.add_related_names([record])
                self.send_json(201, record)
                return

            if path == "/api/members":
                record = library.add_member(
                    body["member_no"],
                    body["name"],
                    body.get("phone", ""),
                    body["email"],
                )
                self.send_json(201, record)
                return

            if path == "/api/loans":
                record = library.borrow_book(body["member_id"], body["book_id"])
                self.send_json(201, record)
                return

            if path.startswith("/api/loans/") and path.endswith("/return"):
                loan_id = path.split("/")[-2]
                record = library.return_book(loan_id)
                self.send_json(200, record)
                return

            if path == "/api/reservations":
                record = library.reserve_book(body["member_id"], body["book_id"])
                self.send_json(201, record)
                return

            if path == "/api/admins/login":
                admin = library.db.find_one("admins", {"username": body["username"]})
                if admin and admin["password"] == hashlib.md5(body["password"].encode()).hexdigest():
                    self.send_json(200, {"message": "登录成功"})
                else:
                    self.send_json(401, {"error": "用户名或密码错误"})
                return

            if path == "/api/login":
                username = str(body.get("username", "")).strip()
                password = str(body.get("password", ""))
                user = library.db.find_one("users", {"username": username})
                password_hash = hashlib.sha256(password.encode("utf-8")).hexdigest()

                if not user or user.get("status") != "active":
                    self.send_json(401, {"error": "用户名或密码错误"})
                    return
                if not hmac.compare_digest(str(user.get("password_hash", "")), password_hash):
                    self.send_json(401, {"error": "用户名或密码错误"})
                    return

                self.send_json(
                    200,
                    {
                        "authenticated": True,
                        "username": user["username"],
                        "role": user.get("role", "user"),
                    },
                )
                return

            self.send_json(404, {"error": "接口不存在"})
        except (KeyError, TypeError, ValueError, LookupError) as error:
            self.send_json(400, {"error": str(error)})
        except Exception as error:
            self.send_json(500, {"error": str(error)})

    def ensure_category(self, name: str) -> dict:
        record = library.db.find_one("categories", {"name": name})
        if record:
            return record
        return library.add_category(name)

    def ensure_author(self, name: str) -> dict:
        record = library.db.find_one("authors", {"name": name})
        if record:
            return record
        return library.add_author(name)

    def do_DELETE(self) -> None:
        path = urlparse(self.path).path
        try:
            if path.startswith("/api/books/"):
                record_id = path.rsplit("/", 1)[-1]
                deleted = library.db.delete("books", record_id)
                self.send_json(200, {"deleted": deleted})
                return

            if path.startswith("/api/members/"):
                record_id = path.rsplit("/", 1)[-1]
                deleted = library.delete_member(record_id)
                self.send_json(200, {"deleted": deleted})
                return

            self.send_json(404, {"error": "接口不存在"})
        except (LookupError, ValueError) as error:
            self.send_json(400, {"error": str(error)})
        except Exception as error:
            self.send_json(500, {"error": str(error)})


if __name__ == "__main__":
    args = parse_args()
    try:
        library = LibraryService(args.db or DEFAULT_DB, remote=args.remote or None)
        if library.remote:
            library.db.stats()
    except Exception as error:
        if args.remote:
            print(f"无法连接远程 Service {args.remote}：{error}", file=sys.stderr)
            raise SystemExit(1) from None
        raise

    if library.remote:
        print(f"数据来源：远程 Service {args.remote}")
    else:
        print(f"数据来源：本地目录 {args.db or DEFAULT_DB}")

    seed_library()
    seed_admin()

    server = LibraryHTTPServer((args.host, args.port), LibraryHandler)
    print("云谷图书馆已启动：")
    for url in access_urls(args.host, args.port):
        print(f"  {url}")
    print("默认管理员 admin / admin123")
    if args.host in ("0.0.0.0", "::"):
        print("警告：图书馆已监听所有网卡，默认密码仅适合本机或受信任内网。")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        library.db.close()
