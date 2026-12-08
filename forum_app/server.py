import argparse
import json
import os
import re
import socket
import sys
import traceback
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from jsonlite_engine.forum_service import (  # noqa: E402
    AuthError,
    ForbiddenError,
    ForumError,
    ForumService,
    public_user,
)

STATIC_DIR = Path(__file__).resolve().parent / "static"
DEFAULT_DB = str(ROOT / "database" / "forum")
FORUM = None

COOKIE_NAME = "forum_session"
MAX_BODY = 1_000_000

CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
}


class ForumHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def handle_error(self, request, client_address):
        error = sys.exc_info()[1]
        if isinstance(error, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
            return
        super().handle_error(request, client_address)


class ForumHandler(BaseHTTPRequestHandler):
    server_version = "ForumServer/1.0"
    protocol_version = "HTTP/1.1"

    # ------------------------------------------------------------ 基础工具

    def log_message(self, format: str, *args) -> None:
        print(f"[{self.log_date_time_string()}] {format % args}")

    def send_json(self, status: int, data, headers: dict | None = None) -> None:
        body = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def read_json(self) -> dict:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            return {}
        if length > MAX_BODY:
            raise ForumError("请求内容过大", 413)
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ForumError("请求体不是合法的 JSON")
        if not isinstance(data, dict):
            raise ForumError("请求体必须是 JSON 对象")
        return data

    def session_token(self) -> str | None:
        header = self.headers.get("Cookie")
        if not header:
            return None
        cookie = SimpleCookie()
        try:
            cookie.load(header)
        except Exception:
            return None
        morsel = cookie.get(COOKIE_NAME)
        return morsel.value if morsel else None

    def current_user(self) -> dict | None:
        return FORUM.resolve_session(self.session_token())

    def require_user(self) -> dict:
        user = self.current_user()
        if user is None:
            raise AuthError("请先登录")
        return user

    @staticmethod
    def require_admin(user: dict | None) -> dict:
        if user is None:
            raise AuthError("请先登录")
        if user.get("role") != "admin":
            raise ForbiddenError("需要管理员权限")
        return user

    def session_cookie(self, token: str) -> dict:
        return {
            "Set-Cookie": (f"{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={30 * 24 * 3600}")
        }

    def clear_cookie(self) -> dict:
        return {"Set-Cookie": f"{COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"}

    @staticmethod
    def int_param(query: dict, name: str, default: int) -> int:
        try:
            return int(query.get(name, default))
        except (TypeError, ValueError):
            return default

    @staticmethod
    def path_id(path: str, pattern: str) -> str | None:
        match = re.fullmatch(pattern, path)
        return match.group(1) if match else None

    # ------------------------------------------------------------ 静态文件

    def serve_static(self, path: str) -> None:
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
        content_type = CONTENT_TYPES.get(file_path.suffix.lower(), "application/octet-stream")
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(content)

    # ------------------------------------------------------------ GET

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        if not path.startswith("/api/"):
            self.serve_static(path)
            return

        try:
            user = self.current_user()
            query = {key: values[0] for key, values in parse_qs(parsed.query).items()}

            if path == "/api/me":
                self.send_json(200, {"user": public_user(user)})
                return
            if path == "/api/stats":
                self.send_json(200, FORUM.stats())
                return
            if path == "/api/categories":
                self.send_json(200, {"items": FORUM.list_categories()})
                return
            if path == "/api/posts":
                self.send_json(
                    200,
                    FORUM.list_posts(
                        category_id=query.get("category", "").strip() or None,
                        author_id=query.get("author", "").strip() or None,
                        keyword=query.get("q", ""),
                        sort=query.get("sort", "latest"),
                        page=self.int_param(query, "page", 1),
                        size=self.int_param(query, "size", 10),
                    ),
                )
                return
            if path == "/api/admin/users":
                self.require_admin(user)
                self.send_json(200, {"items": FORUM.list_users()})
                return

            post_id = self.path_id(path, r"/api/posts/([\w-]+)")
            if post_id:
                self.send_json(
                    200,
                    {
                        "post": FORUM.get_post(
                            post_id,
                            viewer_id=user["_id"] if user else None,
                            count_view=query.get("view") != "0",
                        )
                    },
                )
                return

            post_id = self.path_id(path, r"/api/posts/([\w-]+)/replies")
            if post_id:
                self.send_json(
                    200,
                    FORUM.list_replies(
                        post_id,
                        page=self.int_param(query, "page", 1),
                        size=self.int_param(query, "size", 20),
                    ),
                )
                return

            user_id = self.path_id(path, r"/api/users/([\w-]+)")
            if user_id:
                self.send_json(200, FORUM.get_profile(user_id))
                return

            self.send_json(404, {"error": "接口不存在"})
        except ForumError as error:
            self.send_json(error.status, {"error": str(error)})
        except Exception:
            traceback.print_exc()
            self.send_json(500, {"error": "服务器内部错误"})

    # ------------------------------------------------------------ POST

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        try:
            body = self.read_json()

            if path == "/api/register":
                user = FORUM.register(
                    body.get("username", ""),
                    body.get("password", ""),
                    body.get("display_name", ""),
                )
                token = FORUM.create_session(user["_id"])
                self.send_json(201, {"user": public_user(user)}, self.session_cookie(token))
                return

            if path == "/api/login":
                user = FORUM.authenticate(body.get("username", ""), body.get("password", ""))
                token = FORUM.create_session(user["_id"])
                self.send_json(200, {"user": public_user(user)}, self.session_cookie(token))
                return

            if path == "/api/logout":
                FORUM.destroy_session(self.session_token())
                self.send_json(200, {"ok": True}, self.clear_cookie())
                return

            user = self.require_user()

            if path == "/api/posts":
                post = FORUM.create_post(
                    user,
                    body.get("category_id", ""),
                    body.get("title", ""),
                    body.get("content", ""),
                )
                self.send_json(201, {"post": post})
                return

            if path == "/api/categories":
                self.require_admin(user)
                category = FORUM.create_category(user, body.get("name", ""), body.get("description", ""))
                self.send_json(201, {"category": category})
                return

            if path == "/api/me/password":
                FORUM.change_password(user, body.get("old_password", ""), body.get("new_password", ""))
                self.send_json(200, {"ok": True})
                return

            post_id = self.path_id(path, r"/api/posts/([\w-]+)/replies")
            if post_id:
                reply = FORUM.add_reply(user, post_id, body.get("content", ""))
                self.send_json(201, {"reply": reply})
                return

            post_id = self.path_id(path, r"/api/posts/([\w-]+)/like")
            if post_id:
                self.send_json(200, FORUM.toggle_like(user, post_id))
                return

            post_id = self.path_id(path, r"/api/posts/([\w-]+)/pin")
            if post_id:
                self.send_json(200, FORUM.toggle_pin(user, post_id))
                return

            post_id = self.path_id(path, r"/api/posts/([\w-]+)/lock")
            if post_id:
                self.send_json(200, FORUM.toggle_lock(user, post_id))
                return

            user_id = self.path_id(path, r"/api/admin/users/([\w-]+)/status")
            if user_id:
                self.require_admin(user)
                self.send_json(
                    200,
                    {"user": FORUM.set_user_status(user, user_id, str(body.get("status", "")))},
                )
                return

            user_id = self.path_id(path, r"/api/admin/users/([\w-]+)/role")
            if user_id:
                self.require_admin(user)
                self.send_json(
                    200,
                    {"user": FORUM.set_user_role(user, user_id, str(body.get("role", "")))},
                )
                return

            self.send_json(404, {"error": "接口不存在"})
        except ForumError as error:
            self.send_json(error.status, {"error": str(error)})
        except Exception:
            traceback.print_exc()
            self.send_json(500, {"error": "服务器内部错误"})

    # ------------------------------------------------------------ PUT

    def do_PUT(self) -> None:
        path = urlparse(self.path).path
        try:
            body = self.read_json()
            user = self.require_user()

            if path == "/api/me":
                updated = FORUM.update_profile(user, body.get("display_name", ""), body.get("bio", ""))
                self.send_json(200, {"user": updated})
                return

            post_id = self.path_id(path, r"/api/posts/([\w-]+)")
            if post_id:
                post = FORUM.update_post(user, post_id, body.get("title", ""), body.get("content", ""))
                self.send_json(200, {"post": post})
                return

            self.send_json(404, {"error": "接口不存在"})
        except ForumError as error:
            self.send_json(error.status, {"error": str(error)})
        except Exception:
            traceback.print_exc()
            self.send_json(500, {"error": "服务器内部错误"})

    # ------------------------------------------------------------ DELETE

    def do_DELETE(self) -> None:
        path = urlparse(self.path).path
        try:
            user = self.require_user()

            post_id = self.path_id(path, r"/api/posts/([\w-]+)")
            if post_id:
                self.send_json(200, {"deleted": FORUM.delete_post(user, post_id)})
                return

            reply_id = self.path_id(path, r"/api/replies/([\w-]+)")
            if reply_id:
                self.send_json(200, {"deleted": FORUM.delete_reply(user, reply_id)})
                return

            category_id = self.path_id(path, r"/api/categories/([\w-]+)")
            if category_id:
                self.require_admin(user)
                self.send_json(200, {"deleted": FORUM.delete_category(user, category_id)})
                return

            self.send_json(404, {"error": "接口不存在"})
        except ForumError as error:
            self.send_json(error.status, {"error": str(error)})
        except Exception:
            traceback.print_exc()
            self.send_json(500, {"error": "服务器内部错误"})


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="云谷论坛 / YunGu Forum")
    parser.add_argument(
        "--host",
        default=os.environ.get("FORUM_HOST", "127.0.0.1"),
        help="监听地址；局域网访问用 0.0.0.0（默认 FORUM_HOST 或 127.0.0.1）",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("FORUM_PORT", "8090")),
        help="监听端口（默认 FORUM_PORT 或 8090）",
    )
    parser.add_argument(
        "--db",
        default=os.environ.get("FORUM_DB", ""),
        help="本地数据目录（默认 FORUM_DB 或 database/forum）",
    )
    parser.add_argument(
        "--remote",
        default=os.environ.get("FORUM_REMOTE", ""),
        help="连接 JSONLite Service，例如 127.0.0.1:7000（默认 FORUM_REMOTE）",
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


if __name__ == "__main__":
    args = parse_args()
    try:
        FORUM = ForumService(args.db or DEFAULT_DB, remote=args.remote or None)
        if FORUM.remote:
            # 启动时先确认 Service 可达，避免第一个请求才报错。
            FORUM.db.stats()
    except Exception as error:
        if args.remote:
            print(f"无法连接远程 Service {args.remote}：{error}", file=sys.stderr)
            raise SystemExit(1) from None
        raise

    if FORUM.remote:
        print(f"数据来源：远程 Service {args.remote}")
    else:
        print(f"数据来源：本地目录 {args.db or DEFAULT_DB}")

    server = ForumHTTPServer((args.host, args.port), ForumHandler)
    print("云谷论坛已启动：")
    for url in access_urls(args.host, args.port):
        print(f"  {url}")
    print("管理员 admin / admin123，演示账号 demo / demo123")
    if args.host in ("0.0.0.0", "::"):
        print("警告：论坛已监听所有网卡，默认密码仅适合本机或受信任内网。")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        FORUM.db.close()
