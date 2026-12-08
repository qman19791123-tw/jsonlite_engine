"""JSONLite v0.1 存储内核。

设计目标：
- JSON 逻辑模型不变
- JSONB 二进制物理格式
- WAL + 崩溃恢复 + 多文档事务
- 按需加载 + 有界块缓存
"""

from .engine import JsonEngine, Transaction
from .errors import (
    CorruptionError,
    DeadlockError,
    EngineClosedError,
    EngineError,
    EngineLockedError,
    TransactionConflictError,
    TransactionError,
    ValidationError,
)


def open_engine(root, **kwargs) -> JsonEngine:
    """打开（或创建）一个 v0.1 存储内核目录。"""
    return JsonEngine(root, **kwargs)


__all__ = [
    "JsonEngine",
    "Transaction",
    "open_engine",
    "EngineError",
    "EngineClosedError",
    "EngineLockedError",
    "TransactionError",
    "TransactionConflictError",
    "DeadlockError",
    "ValidationError",
    "CorruptionError",
]
