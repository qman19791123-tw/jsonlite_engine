"""数据库管理工具的数据访问层。

这一层不依赖 Tkinter，方便单独测试；界面只负责收集输入和展示结果。
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any, Iterable, Optional

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jsonlite_engine import JsonDatabase  # noqa: E402
from jsonlite_engine.engine_store import JsonEngineStore  # noqa: E402

_MISSING = object()
DEFAULT_BLOB_THRESHOLD = 150


class DatabaseTool:
    """对 JsonDatabase 的薄封装，补上管理工具需要的差异保存和统计。"""

    def __init__(
        self,
        root: str | Path,
        *,
        blob_threshold: Optional[int] = DEFAULT_BLOB_THRESHOLD,
        auto_migrate_blobs: bool = False,
    ) -> None:
        self.root = Path(root).expanduser().resolve()
        self.is_engine = self._is_engine_root()
        if self.is_engine:
            self.db = JsonEngineStore(
                self.root,
                blob_threshold=blob_threshold or DEFAULT_BLOB_THRESHOLD,
                sync_writes=True,
            )
        else:
            # 管理工具同步落盘，避免关窗或崩溃时丢操作。
            # auto_migrate_blobs=False：仅打开数据库不应偷偷改写旧记录；
            # 需要迁移时由用户在“工具”菜单显式执行。
            self.db = JsonDatabase(
                self.root,
                async_flush=False,
                blob_threshold=blob_threshold,
                auto_migrate_blobs=auto_migrate_blobs,
            )

    def _is_engine_root(self) -> bool:
        manifest = self.root / "manifest.json"
        if not manifest.is_file():
            return False
        try:
            data = json.loads(manifest.read_text(encoding="utf-8"))
        except Exception:
            return False
        return data.get("format") == "jsonlite-engine"

    # ------------------------------------------------------------ 表

    def table_names(self) -> list[str]:
        return self.db.list_tables()

    def table_info(self, table: str) -> dict:
        info = self.db.read_table(table)
        info["indexes"] = self.db.list_indexes(table)
        info["path"] = str(self.root) if self.is_engine else str(self.root / table)
        info["blob_stats"] = self.blob_stats(table)
        return info

    def tables(self) -> list[dict]:
        items = []
        for name in self.table_names():
            info = self.db.read_table(name)
            items.append(
                {
                    "name": name,
                    "count": int(info.get("count", 0)),
                    "columns": len(info.get("columns", [])),
                    "blob_columns": list(info.get("blob_columns", [])),
                    "unique_columns": list(info.get("unique_columns", [])),
                }
            )
        return items

    def create_table(self, name: str, columns: Iterable[str], unique_columns: Iterable[str] = ()) -> dict:
        name = str(name or "").strip()
        if not valid_table_name(name):
            raise ValueError("表名只能包含字母、数字、下划线或连字符")
        columns = list(columns)
        if not columns:
            raise ValueError("至少需要一个列")
        return self.db.create_table(name, columns, unique_columns=unique_columns)

    def add_column(self, table: str, column: str) -> dict:
        column = str(column or "").strip()
        if not column:
            raise ValueError("列名不能为空")
        return self.db.add_column(table, column)

    def create_index(self, table: str, column: str, order: bool = True) -> dict:
        return self.db.create_index(table, column, order=order)

    def set_unique_columns(self, table: str, columns: Iterable[str]) -> dict:
        return self.db.set_unique_columns(table, columns)

    def drop_table(self, table: str) -> bool:
        return self.db.drop_table(table)

    # ------------------------------------------------------------ 记录

    def count(self, table: str, query: Optional[dict] = None) -> int:
        return self.db.count(table, query)

    def records(
        self,
        table: str,
        query: Optional[dict] = None,
        *,
        sort_by: Optional[str] = None,
        reverse: bool = False,
        limit: Optional[int] = None,
        offset: int = 0,
        resolve_blobs: bool = False,
    ) -> list[dict]:
        return self.db.find(
            table,
            query,
            sort_by=sort_by or None,
            reverse=bool(reverse),
            limit=limit,
            offset=max(0, int(offset)),
            resolve_blobs=resolve_blobs,
        )

    def get_record(self, table: str, record_id: str, resolve_blobs: bool = True) -> Optional[dict]:
        return self.db.get(table, record_id, resolve_blobs=resolve_blobs)

    def insert_record(self, table: str, document: dict) -> dict:
        if not isinstance(document, dict):
            raise ValueError("记录必须是 JSON 对象")
        self._check_columns(table, document)
        return self.db.insert(table, document)

    def update_record(self, table: str, record_id: str, document: dict) -> Optional[dict]:
        """按完整记录语义保存：只提交真正变化的字段，缺失的列清空为 null。

        这样未改动的大字段不会被重新写成新 blob，同时编辑器里删掉的键会生效。
        """
        if not isinstance(document, dict):
            raise ValueError("记录必须是 JSON 对象")
        original = self.db.get(table, record_id, resolve_blobs=True)
        if original is None:
            raise ValueError("记录不存在，可能已被删除")
        if "_id" in document and str(document["_id"]) != str(record_id):
            raise ValueError("_id 不可修改")
        self._check_columns(table, document)

        changes: dict[str, Any] = {}
        allowed = self.db.read_table(table)["columns"]
        for column in allowed:
            old = original.get(column, _MISSING)
            new = document.get(column, _MISSING)
            if old is _MISSING and new is _MISSING:
                continue
            if old is _MISSING or new is _MISSING or old != new:
                # JSON 编辑器里删掉的列视为清空成 null，而不是保留旧值。
                changes[column] = None if new is _MISSING else new
        if not changes:
            return self.db.get(table, record_id)
        result = self.db.update(table, record_id, changes)
        # 正文可能从 blob 换成内联或换了新 blob，回收旧文件。
        self.db.gc_blobs(table)
        return result

    def delete_record(self, table: str, record_id: str) -> bool:
        deleted = self.db.delete(table, record_id)
        if deleted:
            self.db.gc_blobs(table)
        return deleted

    def delete_records(self, table: str, record_ids: Iterable[str]) -> int:
        deleted = 0
        for record_id in list(record_ids):
            deleted += 1 if self.db.delete(table, record_id) else 0
        if deleted:
            self.db.gc_blobs(table)
        return deleted

    # ------------------------------------------------------------ blob

    def migrate_blobs(self, table: Optional[str] = None) -> int:
        return self.db.migrate_blobs(table)

    def gc_blobs(self, table: Optional[str] = None) -> int:
        return self.db.gc_blobs(table)

    def blob_stats(self, table: str) -> dict:
        if hasattr(self.db, "blob_stats"):
            return self.db.blob_stats(table)
        blob_dir = self.root / table / self.db.blob_dir
        count = 0
        size = 0
        if blob_dir.is_dir():
            for path in blob_dir.iterdir():
                if path.is_file():
                    count += 1
                    try:
                        size += path.stat().st_size
                    except OSError:
                        pass
        return {"count": count, "bytes": size, "path": str(blob_dir)}

    # ------------------------------------------------------------ 其他

    def refresh(self) -> None:
        self.db.reload()

    def stats(self) -> dict:
        tables = self.tables()
        return {
            "root": str(self.root),
            "tables": len(tables),
            "records": sum(item["count"] for item in tables),
            "blob_columns": sum(len(item["blob_columns"]) for item in tables),
            "disk": self.disk_size(),
        }

    def disk_size(self) -> int:
        total = 0
        if not self.root.is_dir():
            return 0
        for path in self.root.rglob("*"):
            if path.is_file():
                try:
                    total += path.stat().st_size
                except OSError:
                    pass
        return total

    def close(self) -> None:
        self.db.close()

    # ------------------------------------------------------------ 内部

    def _check_columns(self, table: str, document: dict) -> None:
        allowed = set(self.db.read_table(table)["columns"])
        unknown = set(document) - allowed - {"_id"}
        if unknown:
            raise ValueError("未知列：" + ", ".join(sorted(unknown)))


# ---------------------------------------------------------------- 工具函数


def is_blob_ref(value: Any) -> bool:
    return isinstance(value, dict) and len(value) == 1 and isinstance(value.get("$blob"), str)


def parse_query(text: str) -> Optional[dict]:
    text = str(text or "").strip()
    if not text:
        return None
    try:
        query = json.loads(text)
    except json.JSONDecodeError as error:
        raise ValueError(f"查询 JSON 格式错误：{error}") from error
    if not isinstance(query, dict):
        raise ValueError('查询条件必须是 JSON 对象，例如 {"status": "active"}')
    return query


def valid_table_name(name: str) -> bool:
    name = str(name or "").strip()
    return bool(name) and all(ch.isalnum() or ch in "_-" for ch in name)


def split_columns(text: str) -> list[str]:
    parts = re.split(r"[\n,，]+", str(text or ""))
    result: list[str] = []
    for part in parts:
        name = part.strip()
        if name and name not in result:
            result.append(name)
    return result


def json_text(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2, default=str)


def cell_text(value: Any, limit: int = 110) -> str:
    if is_blob_ref(value):
        name = value["$blob"]
        short = name if len(name) <= 16 else name[:15] + "…"
        return f"📎 blob:{short}"
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        text = value.replace("\r\n", "\n").replace("\r", "\n").replace("\n", " ⏎ ")
    else:
        text = json.dumps(value, ensure_ascii=False, default=str)
    if len(text) > limit:
        return text[: limit - 1].rstrip() + "…"
    return text


def format_bytes(size: int) -> str:
    value = float(max(0, int(size)))
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} GB"
