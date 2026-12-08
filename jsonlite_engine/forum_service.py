"""云谷论坛业务层：账号、会话、版块、帖子、回复与点赞。"""

from __future__ import annotations

import hashlib
import hmac
import math
import os
import re
import secrets
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

from .engine.remote_store import RemoteStore
from .engine_store import JsonEngineStore

SESSION_TTL = timedelta(days=30)
PASSWORD_ITERATIONS = 120_000
MAX_PAGE_SIZE = 50
USERNAME_RE = re.compile(r"^[A-Za-z0-9_-]{3,20}$")


class ForumError(Exception):
    """业务异常，status 直接映射为 HTTP 状态码。"""

    status = 400

    def __init__(self, message: str, status: Optional[int] = None) -> None:
        super().__init__(message)
        if status is not None:
            self.status = status


class AuthError(ForumError):
    status = 401


class ForbiddenError(ForumError):
    status = 403


class NotFoundError(ForumError):
    status = 404


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt.encode("utf-8"), PASSWORD_ITERATIONS
    )
    return f"pbkdf2_sha256${PASSWORD_ITERATIONS}${salt}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        algorithm, iterations, salt, digest = str(stored).split("$")
        if algorithm != "pbkdf2_sha256":
            return False
        expected = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), salt.encode("utf-8"), int(iterations)
        ).hex()
    except (TypeError, ValueError):
        return False
    return hmac.compare_digest(expected, digest)


def public_user(user: Optional[dict]) -> Optional[dict]:
    if not user:
        return None
    return {
        "id": user["_id"],
        "username": user.get("username", ""),
        "display_name": user.get("display_name") or user.get("username", ""),
        "role": user.get("role", "user"),
        "bio": user.get("bio", ""),
        "status": user.get("status", "active"),
        "created_at": user.get("created_at", ""),
    }


def _text(value: Any, field: str, minimum: int, maximum: int) -> str:
    text = str(value or "").strip()
    if len(text) < minimum:
        raise ForumError(f"{field}至少需要 {minimum} 个字符")
    if len(text) > maximum:
        raise ForumError(f"{field}不能超过 {maximum} 个字符")
    return text


def _page_args(page: Any, size: Any) -> tuple[int, int]:
    try:
        page = int(page)
    except (TypeError, ValueError):
        page = 1
    try:
        size = int(size)
    except (TypeError, ValueError):
        size = 10
    return max(1, page), min(MAX_PAGE_SIZE, max(1, size))


def _excerpt(content: str, length: int = 140) -> str:
    text = " ".join(str(content or "").split())
    if len(text) <= length:
        return text
    return text[: length - 1].rstrip() + "…"


class ForumService:
    def __init__(self, root: str | Path = "database/forum", *, remote: Optional[str] = None) -> None:
        remote = remote or os.environ.get("FORUM_REMOTE")
        if remote:
            host, port = remote.rsplit(":", 1)
            self.db = RemoteStore(host, int(port))
            self.remote = True
        else:
            # 新内核同步提交；JSONB 存储，长正文外置到 blobs/<表>/。
            self.db = JsonEngineStore(root, blob_threshold=150, sync_writes=True)
            self.remote = False
        # 常用筛选/排序列第一次查询时一次扫描建索引，之后走内存索引。
        self.db.set_index_plan(
            "posts",
            [
                "category_id",
                "author_id",
                "pinned",
                "created_at",
                "last_reply_at",
                "hot_score",
            ],
        )
        self.db.set_index_plan(
            "replies",
            [
                "post_id",
                "author_id",
                "created_at",
                "floor",
            ],
        )
        self.db.set_index_plan(
            "users",
            [
                "username",
                "status",
                "role",
                "created_at",
            ],
        )
        self.db.set_index_plan(
            "sessions",
            [
                "token_hash",
                "user_id",
                "expires_at",
            ],
        )
        self.db.set_index_plan("categories", ["name", "sort_order"])
        self.db.set_index_plan("likes", ["post_id", "user_id"])
        self.db.set_order_plan(
            "posts",
            [
                "created_at",
                "last_reply_at",
                "hot_score",
            ],
        )
        self.db.set_order_plan("replies", ["created_at", "floor"])
        self.db.set_order_plan("users", ["created_at"])
        self.db.set_order_plan("sessions", ["expires_at"])
        self.db.set_order_plan("categories", ["sort_order"])
        self.db.set_text_plan("posts", ["title", "excerpt", "content"])
        self._lock = threading.RLock()
        self._create_tables()
        self._create_indexes()
        self._migrate_post_excerpts()
        self.seed()
        if hasattr(self.db, "start_warmup"):
            self.db.start_warmup(background=True)

    # ------------------------------------------------------------ 表结构

    def _create_tables(self) -> None:
        self.db.create_table(
            "users",
            [
                "username",
                "password_hash",
                "display_name",
                "role",
                "bio",
                "created_at",
                "status",
            ],
            unique_columns=["username"],
        )
        self.db.create_table(
            "categories",
            ["name", "description", "sort_order", "created_at"],
            unique_columns=["name"],
        )
        self.db.create_table(
            "posts",
            [
                "title",
                "content",
                "excerpt",
                "category_id",
                "author_id",
                "created_at",
                "updated_at",
                "last_reply_at",
                "views",
                "reply_count",
                "like_count",
                "hot_score",
                "pinned",
                "locked",
            ],
        )
        self.db.create_table(
            "replies",
            ["post_id", "author_id", "content", "created_at", "floor"],
        )
        self.db.create_table(
            "likes",
            ["post_id", "user_id", "created_at"],
        )
        self.db.create_table(
            "sessions",
            ["token_hash", "user_id", "created_at", "expires_at"],
            unique_columns=["token_hash"],
        )

    def _create_indexes(self) -> None:
        for column in ("created_at", "last_reply_at", "hot_score"):
            self.db.create_index("posts", column)
        for column in ("category_id", "author_id"):
            self.db.create_index("posts", column, order=False)
        self.db.create_index("replies", "created_at")
        self.db.create_index("replies", "post_id", order=False)
        self.db.create_index("likes", "post_id", order=False)

    def _migrate_post_excerpts(self) -> None:
        """旧库补 excerpt 列。

        只有旧 schema 完全没有该列时才回填；已有 excerpt 时不再启动时扫描
        全表，避免 10 万帖子导致启动几十秒。个别缺失记录由 _post_summary
        在展示时按正文现算兜底。
        """
        columns = (
            self.db.column_names("posts")
            if hasattr(self.db, "column_names")
            else self.db.read_table("posts")["columns"]
        )
        if "excerpt" in columns:
            return
        self.db.add_column("posts", "excerpt")
        for post in self.db.find("posts"):
            content = self._content_text(post)
            if content:
                self.db.update("posts", post["_id"], {"excerpt": _excerpt(content)})

    # ------------------------------------------------------------ 演示数据

    def seed(self) -> None:
        admin = self._find_user_by_username("admin")
        if admin is None:
            admin = self.create_user("admin", "admin123", "管理员", role="admin")
        demo = self._find_user_by_username("demo")
        if demo is None:
            demo = self.create_user("demo", "demo123", "示例用户")

        if self.db.count("categories") == 0:
            for index, (name, description) in enumerate(
                (
                    ("综合讨论", "随便聊聊，分享日常与想法"),
                    ("技术交流", "编程、工具与踩坑经验"),
                    ("作品展示", "展示你的项目、设计与写作"),
                    ("站务公告", "论坛公告与使用帮助"),
                )
            ):
                self.db.insert(
                    "categories",
                    {
                        "name": name,
                        "description": description,
                        "sort_order": index,
                        "created_at": now_iso(),
                    },
                )

        if self.db.count("posts") == 0:
            announcement = self.db.find_one("categories", {"name": "站务公告"})
            tech = self.db.find_one("categories", {"name": "技术交流"})
            if announcement is None or tech is None:
                return
            welcome = self.create_post(
                admin,
                announcement["_id"],
                "欢迎来到云谷论坛",
                "这里是云谷论坛的公告版块。\n\n"
                "你可以注册账号、按版块浏览帖子、发帖、回复和点赞。"
                "帖子作者和管理员可以编辑或删除内容，管理员还可以置顶、锁帖和管理用户。\n\n"
                "演示账号：demo / demo123；管理员：admin / admin123。",
            )
            self.db.update("posts", welcome["id"], {"pinned": True})
            article = self.create_post(
                demo,
                tech["_id"],
                "分享：一个只用 Python 标准库的轻量论坛",
                "这个论坛没有第三方依赖：\n"
                "· 后端使用 http.server + jsonlite_engine 文件数据库\n"
                "· 前端是原生 HTML / CSS / JavaScript\n"
                "· 密码使用 PBKDF2 加盐哈希，会话使用 HttpOnly Cookie\n\n"
                "启动方式：python forum_app/server.py，然后访问 http://127.0.0.1:8090",
            )
            self.add_reply(demo, welcome["id"], "收到，界面很清爽！")
            self.add_reply(admin, article["id"], "欢迎分享更多作品。")

    # ------------------------------------------------------------ 账号

    def _find_user_by_username(self, username: str) -> Optional[dict]:
        target = str(username or "").strip().lower()
        if not target:
            return None
        for user in self.db.find("users"):
            if str(user.get("username", "")).lower() == target:
                return user
        return None

    def create_user(self, username: str, password: str, display_name: str = "", role: str = "user") -> dict:
        username = str(username or "").strip()
        if not USERNAME_RE.fullmatch(username):
            raise ForumError("用户名需为 3-20 位字母、数字、下划线或连字符")
        password = str(password or "")
        if len(password) < 6:
            raise ForumError("密码至少需要 6 位")
        if len(password) > 128:
            raise ForumError("密码不能超过 128 位")
        if self._find_user_by_username(username):
            raise ForumError("该用户名已被注册")
        display_name = _text(display_name or username, "昵称", 1, 24)
        return self.db.insert(
            "users",
            {
                "username": username,
                "password_hash": hash_password(password),
                "display_name": display_name,
                "role": "admin" if role == "admin" else "user",
                "bio": "",
                "created_at": now_iso(),
                "status": "active",
            },
        )

    def register(self, username: str, password: str, display_name: str = "") -> dict:
        return self.create_user(username, password, display_name)

    def authenticate(self, username: str, password: str) -> dict:
        user = self._find_user_by_username(username)
        if user is None or not verify_password(str(password or ""), user.get("password_hash", "")):
            raise AuthError("用户名或密码错误")
        if user.get("status") != "active":
            raise ForbiddenError("账号已被禁用，请联系管理员")
        return user

    def create_session(self, user_id: str) -> str:
        # 顺手清理过期会话，避免登录记录无限增长。
        self.db.delete_many("sessions", {"expires_at": {"$lt": now_iso()}})
        token = secrets.token_urlsafe(32)
        self.db.insert(
            "sessions",
            {
                "token_hash": hashlib.sha256(token.encode("utf-8")).hexdigest(),
                "user_id": user_id,
                "created_at": now_iso(),
                "expires_at": (datetime.now(timezone.utc) + SESSION_TTL).isoformat(timespec="microseconds"),
            },
        )
        return token

    def resolve_session(self, token: Optional[str]) -> Optional[dict]:
        if not token:
            return None
        digest = hashlib.sha256(str(token).encode("utf-8")).hexdigest()
        session = self.db.find_one("sessions", {"token_hash": digest})
        if session is None:
            return None
        if str(session.get("expires_at", "")) <= now_iso():
            self.db.delete("sessions", session["_id"])
            return None
        user = self.db.get("users", session.get("user_id", ""))
        if user is None or user.get("status") != "active":
            return None
        return user

    def destroy_session(self, token: Optional[str]) -> None:
        if not token:
            return
        digest = hashlib.sha256(str(token).encode("utf-8")).hexdigest()
        session = self.db.find_one("sessions", {"token_hash": digest})
        if session is not None:
            self.db.delete("sessions", session["_id"])

    def update_profile(self, actor: dict, display_name: str, bio: str) -> dict:
        self._require_user(actor)
        display_name = _text(display_name, "昵称", 1, 24)
        bio = str(bio or "").strip()
        if len(bio) > 200:
            raise ForumError("个人简介不能超过 200 个字符")
        updated = self.db.update(
            "users",
            actor["_id"],
            {
                "display_name": display_name,
                "bio": bio,
            },
        )
        return public_user(updated)

    def change_password(self, actor: dict, old_password: str, new_password: str) -> None:
        self._require_user(actor)
        if not verify_password(str(old_password or ""), actor.get("password_hash", "")):
            raise ForumError("原密码不正确")
        new_password = str(new_password or "")
        if len(new_password) < 6:
            raise ForumError("新密码至少需要 6 位")
        if len(new_password) > 128:
            raise ForumError("新密码不能超过 128 位")
        self.db.update("users", actor["_id"], {"password_hash": hash_password(new_password)})

    # ------------------------------------------------------------ 权限与工具

    def _require_user(self, actor: Optional[dict]) -> dict:
        if not actor:
            raise AuthError("请先登录")
        return actor

    def _require_admin(self, actor: Optional[dict]) -> dict:
        self._require_user(actor)
        if actor.get("role") != "admin":
            raise ForbiddenError("需要管理员权限")
        return actor

    def _require_owner_or_admin(self, actor: Optional[dict], owner_id: str) -> dict:
        self._require_user(actor)
        if actor["_id"] != owner_id and actor.get("role") != "admin":
            raise ForbiddenError("没有权限执行该操作")
        return actor

    def _require_post(self, post_id: str) -> dict:
        post = self.db.get("posts", str(post_id or ""))
        if post is None:
            raise NotFoundError("帖子不存在")
        return post

    @staticmethod
    def _like_id(post_id: str, user_id: str) -> str:
        return f"{post_id}_{user_id}"

    @staticmethod
    def _category_brief(category: Optional[dict]) -> Optional[dict]:
        if category is None:
            return None
        return {
            "id": category["_id"],
            "name": category.get("name", ""),
            "description": category.get("description", ""),
        }

    @staticmethod
    def _author_brief(user: Optional[dict]) -> dict:
        if user is None:
            return {"id": "", "username": "", "display_name": "已注销用户"}
        return {
            "id": user["_id"],
            "username": user.get("username", ""),
            "display_name": user.get("display_name") or user.get("username", ""),
        }

    def _content_text(self, post: dict) -> str:
        """读取帖子正文；内容被 jsonlite_engine 外置时按需读取 blob 原文。"""
        content = post.get("content", "")
        if isinstance(content, dict):
            value = self.db.read_blob("posts", post["_id"], "content")
            return str(value or "")
        return str(content or "")

    def _post_summary(self, post: dict) -> dict:
        excerpt = post.get("excerpt")
        if not isinstance(excerpt, str) or not excerpt:
            excerpt = _excerpt(self._content_text(post))
        return {
            "id": post["_id"],
            "title": post.get("title", ""),
            "excerpt": excerpt,
            "created_at": post.get("created_at", ""),
            "updated_at": post.get("updated_at", ""),
            "last_reply_at": post.get("last_reply_at", ""),
            "views": int(post.get("views", 0)),
            "reply_count": int(post.get("reply_count", 0)),
            "like_count": int(post.get("like_count", 0)),
            "hot_score": int(post.get("hot_score", 0)),
            "pinned": bool(post.get("pinned")),
            "locked": bool(post.get("locked")),
            "author": self._author_brief(self.db.get("users", post.get("author_id", ""))),
            "category": self._category_brief(self.db.get("categories", post.get("category_id", ""))),
        }

    def _reply_text(self, reply: dict) -> str:
        """读取回复正文；长回复被外置时按需读取 blob 原文。"""
        content = reply.get("content", "")
        if isinstance(content, dict):
            value = self.db.read_blob("replies", reply["_id"], "content")
            return str(value or "")
        return str(content or "")

    def _reply_public(self, reply: dict) -> dict:
        return {
            "id": reply["_id"],
            "content": self._reply_text(reply),
            "created_at": reply.get("created_at", ""),
            "floor": int(reply.get("floor", 0)),
            "author": self._author_brief(self.db.get("users", reply.get("author_id", ""))),
        }

    def _bump_metrics(
        self, post_id: str, *, views: int = 0, replies: int = 0, likes: int = 0
    ) -> Optional[dict]:
        with self._lock:
            post = self.db.get("posts", post_id)
            if post is None:
                return None
            new_views = max(0, int(post.get("views", 0)) + views)
            new_replies = max(0, int(post.get("reply_count", 0)) + replies)
            new_likes = max(0, int(post.get("like_count", 0)) + likes)
            return self.db.update(
                "posts",
                post_id,
                {
                    "views": new_views,
                    "reply_count": new_replies,
                    "like_count": new_likes,
                    "hot_score": new_views + new_replies * 5 + new_likes * 3,
                },
            )

    # ------------------------------------------------------------ 版块

    def list_categories(self) -> list[dict]:
        items = []
        for category in self.db.find("categories", sort_by="sort_order"):
            category_id = category["_id"]
            last = self.db.find_one(
                "posts",
                {"category_id": category_id},
                sort_by="last_reply_at",
                reverse=True,
            )
            items.append(
                {
                    **self._category_brief(category),
                    "sort_order": int(category.get("sort_order", 0)),
                    "created_at": category.get("created_at", ""),
                    "post_count": self.db.count("posts", {"category_id": category_id}),
                    "last_post_at": last.get("last_reply_at", "") if last else "",
                }
            )
        return items

    def create_category(self, actor: Optional[dict], name: str, description: str = "") -> dict:
        self._require_admin(actor)
        name = _text(name, "版块名称", 2, 20)
        description = str(description or "").strip()
        if len(description) > 100:
            raise ForumError("版块说明不能超过 100 个字符")
        if self.db.find_one("categories", {"name": name}) is not None:
            raise ForumError("版块名称已存在")
        category = self.db.insert(
            "categories",
            {
                "name": name,
                "description": description,
                "sort_order": self.db.count("categories"),
                "created_at": now_iso(),
            },
        )
        return {"id": category["_id"], "name": name, "description": description}

    def delete_category(self, actor: Optional[dict], category_id: str) -> bool:
        self._require_admin(actor)
        if self.db.get("categories", category_id) is None:
            raise NotFoundError("版块不存在")
        if self.db.count("posts", {"category_id": category_id}) > 0:
            raise ForumError("版块下还有帖子，无法删除")
        return self.db.delete("categories", category_id)

    # ------------------------------------------------------------ 帖子

    def list_posts(
        self,
        category_id: Optional[str] = None,
        author_id: Optional[str] = None,
        keyword: str = "",
        sort: str = "latest",
        page: Any = 1,
        size: Any = 10,
    ) -> dict:
        page, size = _page_args(page, size)
        query: dict[str, Any] = {}
        if category_id:
            query["category_id"] = category_id
        if author_id:
            query["author_id"] = author_id
        sort_key = {"hot": "hot_score", "active": "last_reply_at"}.get(sort, "created_at")
        keyword = str(keyword or "").strip().lower()
        offset = (page - 1) * size
        total = self.db.count("posts", query or None)

        if keyword:
            search = getattr(self.db, "search_text", None)
            if search is not None:
                total, posts = search(
                    "posts",
                    keyword,
                    columns=("title", "excerpt", "content"),
                    query=query or None,
                    sort_by=sort_key,
                    reverse=True,
                    limit=size,
                    offset=offset,
                )
            else:
                matched = self.db.find("posts", query or None, sort_by=sort_key, reverse=True)
                matched = [
                    post
                    for post in matched
                    if keyword in post.get("title", "").lower() or keyword in self._content_text(post).lower()
                ]
                total = len(matched)
                posts = matched[offset : offset + size]
        elif sort in ("latest", "active"):
            # 置顶帖单独取，再拼普通帖；分页仍保持“置顶优先”。
            pinned_query = {**query, "pinned": True}
            normal_query = {**query, "pinned": False}
            pinned_total = self.db.count("posts", pinned_query)
            if offset < pinned_total:
                posts = self.db.find(
                    "posts",
                    pinned_query,
                    sort_by=sort_key,
                    reverse=True,
                    limit=size,
                    offset=offset,
                )
                remaining = size - len(posts)
                if remaining > 0:
                    posts += self.db.find(
                        "posts",
                        normal_query,
                        sort_by=sort_key,
                        reverse=True,
                        limit=remaining,
                        offset=0,
                    )
            else:
                posts = self.db.find(
                    "posts",
                    normal_query,
                    sort_by=sort_key,
                    reverse=True,
                    limit=size,
                    offset=offset - pinned_total,
                )
        else:
            posts = self.db.find(
                "posts",
                query or None,
                sort_by=sort_key,
                reverse=True,
                limit=size,
                offset=offset,
            )

        items = [self._post_summary(post) for post in posts]
        return {
            "items": items,
            "total": total,
            "page": page,
            "size": size,
            "pages": max(1, math.ceil(total / size)),
        }

    def create_post(self, actor: Optional[dict], category_id: str, title: str, content: str) -> dict:
        self._require_user(actor)
        category = self.db.get("categories", str(category_id or ""))
        if category is None:
            raise ForumError("请选择有效的版块")
        title = _text(title, "标题", 2, 80)
        content = _text(content, "正文", 1, 20_000)
        stamp = now_iso()
        post = self.db.insert(
            "posts",
            {
                "title": title,
                "content": content,
                # 列表页只读短摘要，正文超过阈值由 jsonlite_engine 外置到 blobs/。
                "excerpt": _excerpt(content),
                "category_id": category["_id"],
                "author_id": actor["_id"],
                "created_at": stamp,
                "updated_at": stamp,
                "last_reply_at": stamp,
                "views": 0,
                "reply_count": 0,
                "like_count": 0,
                "hot_score": 0,
                "pinned": False,
                "locked": False,
            },
        )
        return self._post_summary(post)

    def get_post(self, post_id: str, viewer_id: Optional[str] = None, count_view: bool = True) -> dict:
        post = self._require_post(post_id)
        if count_view:
            post = self._bump_metrics(post_id, views=1) or post
        detail = self._post_summary(post)
        detail["content"] = self._content_text(post)
        detail["liked"] = bool(viewer_id and self.db.get("likes", self._like_id(post_id, viewer_id)))
        return detail

    def update_post(self, actor: Optional[dict], post_id: str, title: str, content: str) -> dict:
        post = self._require_post(post_id)
        self._require_owner_or_admin(actor, post.get("author_id", ""))
        title = _text(title, "标题", 2, 80)
        content = _text(content, "正文", 1, 20_000)
        updated = self.db.update(
            "posts",
            post_id,
            {
                "title": title,
                "content": content,
                "excerpt": _excerpt(content),
                "updated_at": now_iso(),
            },
        )
        # 正文可能从 blob 变成内联（或换了新 blob），回收不再被引用的旧文件。
        self.db.gc_blobs("posts")
        return self._post_summary(updated or post)

    def delete_post(self, actor: Optional[dict], post_id: str) -> bool:
        post = self._require_post(post_id)
        self._require_owner_or_admin(actor, post.get("author_id", ""))
        with self._lock:
            self.db.delete_many("replies", {"post_id": post_id})
            self.db.delete_many("likes", {"post_id": post_id})
            deleted = self.db.delete("posts", post_id)
            # 帖子和回复删除后，清理不再被任何记录引用的 blob 文件。
            self.db.gc_blobs("replies")
            self.db.gc_blobs("posts")
            return deleted

    def toggle_pin(self, actor: Optional[dict], post_id: str) -> dict:
        self._require_admin(actor)
        post = self._require_post(post_id)
        updated = self.db.update("posts", post_id, {"pinned": not bool(post.get("pinned"))})
        return {"pinned": bool(updated.get("pinned")) if updated else False}

    def toggle_lock(self, actor: Optional[dict], post_id: str) -> dict:
        self._require_admin(actor)
        post = self._require_post(post_id)
        updated = self.db.update("posts", post_id, {"locked": not bool(post.get("locked"))})
        return {"locked": bool(updated.get("locked")) if updated else False}

    def toggle_like(self, actor: Optional[dict], post_id: str) -> dict:
        self._require_user(actor)
        self._require_post(post_id)
        like_id = self._like_id(post_id, actor["_id"])
        with self._lock:
            if self.db.get("likes", like_id) is not None:
                self.db.delete("likes", like_id)
                updated = self._bump_metrics(post_id, likes=-1)
                return {
                    "liked": False,
                    "like_count": int(updated.get("like_count", 0)) if updated else 0,
                }
            self.db.insert(
                "likes",
                {
                    "_id": like_id,
                    "post_id": post_id,
                    "user_id": actor["_id"],
                    "created_at": now_iso(),
                },
            )
            updated = self._bump_metrics(post_id, likes=1)
            return {
                "liked": True,
                "like_count": int(updated.get("like_count", 0)) if updated else 0,
            }

    # ------------------------------------------------------------ 回复

    def list_replies(self, post_id: str, page: Any = 1, size: Any = 20) -> dict:
        self._require_post(post_id)
        page, size = _page_args(page, size)
        total = self.db.count("replies", {"post_id": post_id})
        # 回复正文也可能超过阈值被外置，展示时按需展开 blob。
        replies = self.db.find(
            "replies",
            {"post_id": post_id},
            sort_by="created_at",
            limit=size,
            offset=(page - 1) * size,
            resolve_blobs=True,
        )
        return {
            "items": [self._reply_public(reply) for reply in replies],
            "total": total,
            "page": page,
            "size": size,
            "pages": max(1, math.ceil(total / size)),
        }

    def add_reply(self, actor: Optional[dict], post_id: str, content: str) -> dict:
        self._require_user(actor)
        post = self._require_post(post_id)
        if post.get("locked") and actor.get("role") != "admin":
            raise ForbiddenError("帖子已锁定，暂时无法回复")
        content = _text(content, "回复内容", 1, 5000)
        with self._lock:
            post = self.db.get("posts", post_id) or post
            # 删除回复会留下楼层空号，新楼层取历史最大楼层 + 1，避免重号。
            floors = [int(item.get("floor", 0)) for item in self.db.find("replies", {"post_id": post_id})]
            reply = self.db.insert(
                "replies",
                {
                    "post_id": post_id,
                    "author_id": actor["_id"],
                    "content": content,
                    "created_at": now_iso(),
                    "floor": max(floors, default=0) + 1,
                },
            )
            self._bump_metrics(post_id, replies=1)
            self.db.update("posts", post_id, {"last_reply_at": reply["created_at"]})
            # insert 返回的是 blob 链接，重新读取才能拿到正文原文。
            reply = self.db.get("replies", reply["_id"], resolve_blobs=True) or reply
        return self._reply_public(reply)

    def delete_reply(self, actor: Optional[dict], reply_id: str) -> bool:
        self._require_user(actor)
        reply = self.db.get("replies", reply_id)
        if reply is None:
            raise NotFoundError("回复不存在")
        post = self.db.get("posts", reply.get("post_id", ""))
        if post is None:
            raise NotFoundError("帖子不存在")
        if (
            actor["_id"] != reply.get("author_id")
            and actor["_id"] != post.get("author_id")
            and actor.get("role") != "admin"
        ):
            raise ForbiddenError("没有权限删除这条回复")
        with self._lock:
            self.db.delete("replies", reply_id)
            remaining = self.db.count("replies", {"post_id": post["_id"]})
            self._bump_metrics(post["_id"], replies=remaining - int(post.get("reply_count", 0)))
            last = self.db.find_one(
                "replies",
                {"post_id": post["_id"]},
                sort_by="created_at",
                reverse=True,
            )
            self.db.update(
                "posts",
                post["_id"],
                {
                    "last_reply_at": last.get("created_at", "") if last else post.get("created_at", ""),
                },
            )
            # 长回复的外置文件在删除记录后已无引用，回收掉。
            self.db.gc_blobs("replies")
        return True

    # ------------------------------------------------------------ 用户与管理

    def get_profile(self, user_id: str) -> dict:
        user = self.db.get("users", str(user_id or ""))
        if user is None:
            raise NotFoundError("用户不存在")
        return {
            "user": public_user(user),
            "stats": {
                "posts": self.db.count("posts", {"author_id": user["_id"]}),
                "replies": self.db.count("replies", {"author_id": user["_id"]}),
            },
        }

    def list_users(self) -> list[dict]:
        items = []
        for user in self.db.find("users", sort_by="created_at"):
            items.append(
                {
                    **public_user(user),
                    "post_count": self.db.count("posts", {"author_id": user["_id"]}),
                    "reply_count": self.db.count("replies", {"author_id": user["_id"]}),
                }
            )
        return items

    def set_user_status(self, actor: Optional[dict], user_id: str, status: str) -> dict:
        self._require_admin(actor)
        if status not in ("active", "banned"):
            raise ForumError("无效的账号状态")
        if actor["_id"] == user_id:
            raise ForumError("不能修改自己的账号状态")
        if self.db.get("users", user_id) is None:
            raise NotFoundError("用户不存在")
        updated = self.db.update("users", user_id, {"status": status})
        if status == "banned":
            self.db.delete_many("sessions", {"user_id": user_id})
        return public_user(updated)

    def set_user_role(self, actor: Optional[dict], user_id: str, role: str) -> dict:
        self._require_admin(actor)
        if role not in ("user", "admin"):
            raise ForumError("无效的用户角色")
        if actor["_id"] == user_id:
            raise ForumError("不能修改自己的角色")
        if self.db.get("users", user_id) is None:
            raise NotFoundError("用户不存在")
        return public_user(self.db.update("users", user_id, {"role": role}))

    def stats(self) -> dict:
        latest = self.db.find_one("users", {}, sort_by="created_at", reverse=True)
        return {
            "users": self.db.count("users"),
            "posts": self.db.count("posts"),
            "replies": self.db.count("replies"),
            "categories": self.db.count("categories"),
            "latest_user": public_user(latest),
        }
