//! 存储引擎错误类型。
//!
//! 与 Python 版异常层次保持一致：所有错误都归入 [`EngineError`]，
//! 调用方通过 variant 区分「已被占用」「事务冲突」「磁盘损坏」等场景。

use std::fmt;

/// 存储引擎统一错误。
#[derive(Debug)]
pub enum EngineError {
    /// 数据库已被另一个进程独占。
    Locked(String),
    /// 引擎已关闭或快照已关闭。
    Closed(String),
    /// 事务状态错误（未开始、已结束、行锁超时）。
    Transaction(String),
    /// 快照隔离下的写写冲突。
    Conflict(String),
    /// 行锁等待形成死锁。
    Deadlock(String),
    /// 参数或文档校验失败。
    Validation(String),
    /// 磁盘格式损坏，不能安全继续。
    Corruption(String),
    /// WAL 中间记录损坏。
    WalCorruption(String),
    /// Segment 索引或记录损坏。
    SegmentCorruption(String),
    /// JSONB 编解码失败。
    Jsonb(String),
    /// 引擎内部状态异常。
    Internal(String),
    /// 底层 IO 错误。
    Io(std::io::Error),
}

impl EngineError {
    /// 是否为数据损坏类错误（维护工具据此决定是否修复）。
    pub fn is_corruption(&self) -> bool {
        matches!(
            self,
            EngineError::Corruption(_)
                | EngineError::WalCorruption(_)
                | EngineError::SegmentCorruption(_)
        )
    }

    /// 稳定的错误分类名，便于 API 层返回 error.code。
    pub fn code(&self) -> &'static str {
        match self {
            EngineError::Locked(_) => "engine_locked",
            EngineError::Closed(_) => "engine_closed",
            EngineError::Transaction(_) => "transaction_error",
            EngineError::Conflict(_) => "transaction_conflict",
            EngineError::Deadlock(_) => "deadlock",
            EngineError::Validation(_) => "validation_error",
            EngineError::Corruption(_) => "corruption",
            EngineError::WalCorruption(_) => "wal_corruption",
            EngineError::SegmentCorruption(_) => "segment_corruption",
            EngineError::Jsonb(_) => "jsonb_error",
            EngineError::Internal(_) => "internal_error",
            EngineError::Io(_) => "io_error",
        }
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EngineError::Locked(m) => write!(f, "数据库已被另一个进程占用：{m}"),
            EngineError::Closed(m) => write!(f, "{m}"),
            EngineError::Transaction(m) => write!(f, "{m}"),
            EngineError::Conflict(m) => write!(f, "{m}"),
            EngineError::Deadlock(m) => write!(f, "{m}"),
            EngineError::Validation(m) => write!(f, "{m}"),
            EngineError::Corruption(m) => write!(f, "{m}"),
            EngineError::WalCorruption(m) => write!(f, "{m}"),
            EngineError::SegmentCorruption(m) => write!(f, "{m}"),
            EngineError::Jsonb(m) => write!(f, "{m}"),
            EngineError::Internal(m) => write!(f, "{m}"),
            EngineError::Io(e) => write!(f, "IO 错误：{e}"),
        }
    }
}

impl std::error::Error for EngineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            EngineError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for EngineError {
    fn from(value: std::io::Error) -> Self {
        EngineError::Io(value)
    }
}

impl From<serde_json::Error> for EngineError {
    fn from(value: serde_json::Error) -> Self {
        EngineError::Corruption(format!("JSON 解析失败：{value}"))
    }
}

/// 便捷宏：返回 `EngineError::Validation`。
#[macro_export]
macro_rules! validation_err {
    ($($arg:tt)*) => {
        return Err($crate::errors::EngineError::Validation(format!($($arg)*)))
    };
}
