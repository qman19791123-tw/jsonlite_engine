"""JSONLite Engine：嵌入式 JSONB 数据库。

旧文件布局 JsonDatabase 与新 JSONB/WAL 内核并存。
"""

__version__ = "0.1.0"

from .engine import JsonEngine, open_engine
from .engine_store import JsonEngineStore
from .json_database import JsonDatabase


def open_database(root) -> JsonDatabase:
    """打开（或创建）位于 root 的数据库目录。"""
    return JsonDatabase(root)


__all__ = [
    "JsonDatabase",
    "open_database",
    "JsonEngine",
    "open_engine",
    "JsonEngineStore",
]
