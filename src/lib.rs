//! JSONLite 存储内核的 Rust 移植。
//!
//! 设计文档见 `jsonlite_engine/engine/DESIGN.md`；磁盘格式与 Python 版
//! 字节兼容，便于双向对拍。

pub mod backup;
pub mod cache;
pub mod engine;
pub mod errors;
pub mod expression;
pub mod files;
pub mod jsonb;
pub mod maintenance;
pub mod protocol;
pub mod search;
pub mod segment;
pub mod server;
pub mod store;
pub mod value;
pub mod wal;
pub mod write_queue;

pub use cache::{BlockCache, CacheStats};
pub use engine::{
    EngineConfig, EngineSnapshotInfo, EngineStats, JsonEngine, RowLockManager, Snapshot, Transaction,
};
pub use errors::EngineError;
pub use store::{JsonEngineStore, OnlineBackupInfo, StoreOptions};
pub use value::Value;

/// 引擎包版本。
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
