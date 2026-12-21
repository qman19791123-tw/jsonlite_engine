//! 无头 HTTP 数据传输协议常量。
//!
//! 当前所有响应统一携带 `X-Jsonlite-Protocol: http/1` 与
//! `X-Jsonlite-Protocol-Version: 1`。协议名和版本头预留给后续自定义二进制 /
//! 流式协议扩展；新协议只能在版本头升级时启用，旧客户端可按头降级。
//! 业务数据（`/api/backup/*`、`/api/health` 等）使用同一组头。

/// 协议族名称。
pub const PROTOCOL_NAME: &str = "jsonlite-headless-http";
/// 协议版本号（字符串形式，便于放进响应头）。
pub const PROTOCOL_VERSION: &str = "1";
/// 协议版本头。
pub const PROTOCOL_HEADER: &str = "X-Jsonlite-Protocol";
/// 协议版本头取值。
pub const PROTOCOL_HEADER_VALUE: &str = "http/1";
/// 数值版本头（便于客户端做能力判断）。
pub const PROTOCOL_VERSION_HEADER: &str = "X-Jsonlite-Protocol-Version";
/// 协议版本数值头取值。
pub const PROTOCOL_VERSION_HEADER_VALUE: &str = "1";

/// 以 `(名称, 值)` 形式返回固定协议头，供 HTTP 响应与健康检查复用。
pub fn protocol_header_pairs() -> [(&'static str, &'static str); 2] {
    [
        (PROTOCOL_HEADER, PROTOCOL_HEADER_VALUE),
        (PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION_HEADER_VALUE),
    ]
}
