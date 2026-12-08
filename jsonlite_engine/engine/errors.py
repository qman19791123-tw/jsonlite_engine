class EngineError(Exception):
    """存储引擎基础异常。"""


class EngineLockedError(EngineError):
    """数据库已被另一个进程独占。"""


class EngineClosedError(EngineError):
    """引擎已关闭。"""


class TransactionError(EngineError):
    """事务状态错误。"""


class TransactionConflictError(TransactionError):
    """快照隔离下的写写冲突。"""


class DeadlockError(TransactionError):
    """行锁等待形成死锁。"""


class ValidationError(EngineError):
    """参数或文档校验失败。"""


class CorruptionError(EngineError):
    """磁盘格式损坏，不能安全继续。"""


class WALCorruptionError(CorruptionError):
    """WAL 中间记录损坏。"""


class SegmentCorruptionError(CorruptionError):
    """Segment 索引或记录损坏。"""
