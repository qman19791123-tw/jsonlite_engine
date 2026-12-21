//! JSONB：保留 JSON 语义的二进制编码，与 Python 版逐字节一致。
//!
//! ```text
//! NULL      0x00
//! FALSE     0x01
//! TRUE      0x02
//! INT       0x03 + zigzag varint
//! FLOAT     0x04 + 8 字节 IEEE754（小端）
//! STRING    0x05 + varint 长度 + UTF-8
//! ARRAY     0x06 + varint 元素数 + 元素...
//! OBJECT    0x07 + varint 键数 + (varint 键长度 + UTF-8 键 + 值)...
//! DECIMAL   0x08 + varint 长度 + 十进制字符串
//! DATETIME  0x09 + varint 长度 + ISO 8601 字符串
//! DATE      0x0A + varint 长度 + ISO 日期字符串
//! UUID      0x0B + varint 长度 + UUID 字符串
//! ```

use crate::value::Value;

pub const TAG_NULL: u8 = 0x00;
pub const TAG_FALSE: u8 = 0x01;
pub const TAG_TRUE: u8 = 0x02;
pub const TAG_INT: u8 = 0x03;
pub const TAG_FLOAT: u8 = 0x04;
pub const TAG_STRING: u8 = 0x05;
pub const TAG_ARRAY: u8 = 0x06;
pub const TAG_OBJECT: u8 = 0x07;
pub const TAG_DECIMAL: u8 = 0x08;
pub const TAG_DATETIME: u8 = 0x09;
pub const TAG_DATE: u8 = 0x0A;
pub const TAG_UUID: u8 = 0x0B;

/// 最大嵌套深度。
pub const MAX_DEPTH: usize = 256;

/// JSONB 编解码错误。
#[derive(Debug, Clone)]
pub struct JsonbError(pub String);

impl std::fmt::Display for JsonbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for JsonbError {}

impl From<JsonbError> for crate::errors::EngineError {
    fn from(value: JsonbError) -> Self {
        crate::errors::EngineError::Jsonb(value.0)
    }
}

fn write_varint(mut value: u128, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push(((value & 0x7F) as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn read_varint(data: &[u8], mut pos: usize) -> Result<(u128, usize), JsonbError> {
    let mut result: u128 = 0;
    let mut shift: u32 = 0;
    loop {
        let byte = *data
            .get(pos)
            .ok_or_else(|| JsonbError("varint 被截断".into()))?;
        pos += 1;
        result |= ((byte & 0x7F) as u128) << shift;
        if byte & 0x80 == 0 {
            return Ok((result, pos));
        }
        shift += 7;
        if shift > 128 {
            return Err(JsonbError("varint 过长".into()));
        }
    }
}

/// 与 Python 版一致的 zigzag 编码（作用于 i128）。
fn zigzag(value: i128) -> u128 {
    ((value as u128) << 1) ^ ((value >> 127) as u128)
}

fn unzigzag(value: u128) -> i128 {
    ((value >> 1) as i128) ^ -((value & 1) as i128)
}

fn write_str_body(value: &str, out: &mut Vec<u8>) {
    write_varint(value.len() as u128, out);
    out.extend_from_slice(value.as_bytes());
}

fn read_str_body(data: &[u8], pos: usize) -> Result<(String, usize), JsonbError> {
    let (length, pos) = read_varint(data, pos)?;
    let end = pos
        .checked_add(length as usize)
        .ok_or_else(|| JsonbError("字符串长度越界".into()))?;
    if end > data.len() {
        return Err(JsonbError("字符串被截断".into()));
    }
    let text = std::str::from_utf8(&data[pos..end])
        .map_err(|e| JsonbError(format!("非法 UTF-8 字符串：{e}")))?;
    Ok((text.to_string(), end))
}

fn encode(value: &Value, out: &mut Vec<u8>, depth: usize) -> Result<(), JsonbError> {
    if depth > MAX_DEPTH {
        return Err(JsonbError("JSON 嵌套过深".into()));
    }
    match value {
        Value::Null => out.push(TAG_NULL),
        Value::Bool(false) => out.push(TAG_FALSE),
        Value::Bool(true) => out.push(TAG_TRUE),
        Value::Int(v) => {
            out.push(TAG_INT);
            write_varint(zigzag(*v), out);
        }
        Value::Float(v) => {
            out.push(TAG_FLOAT);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::Decimal(s) => {
            out.push(TAG_DECIMAL);
            write_str_body(s, out);
        }
        Value::DateTime(s) => {
            out.push(TAG_DATETIME);
            write_str_body(s, out);
        }
        Value::Date(s) => {
            out.push(TAG_DATE);
            write_str_body(s, out);
        }
        Value::Uuid(s) => {
            out.push(TAG_UUID);
            write_str_body(s, out);
        }
        Value::Str(s) => {
            out.push(TAG_STRING);
            write_str_body(s, out);
        }
        Value::Array(items) => {
            out.push(TAG_ARRAY);
            write_varint(items.len() as u128, out);
            for item in items {
                encode(item, out, depth + 1)?;
            }
        }
        Value::Object(map) => {
            out.push(TAG_OBJECT);
            write_varint(map.len() as u128, out);
            for (key, item) in map {
                write_str_body(key, out);
                encode(item, out, depth + 1)?;
            }
        }
    }
    Ok(())
}

fn decode(data: &[u8], pos: usize, depth: usize) -> Result<(Value, usize), JsonbError> {
    if depth > MAX_DEPTH {
        return Err(JsonbError("JSON 嵌套过深".into()));
    }
    let tag = *data
        .get(pos)
        .ok_or_else(|| JsonbError("JSONB 数据被截断".into()))?;
    let pos = pos + 1;
    match tag {
        TAG_NULL => Ok((Value::Null, pos)),
        TAG_FALSE => Ok((Value::Bool(false), pos)),
        TAG_TRUE => Ok((Value::Bool(true), pos)),
        TAG_INT => {
            let (raw, pos) = read_varint(data, pos)?;
            Ok((Value::Int(unzigzag(raw)), pos))
        }
        TAG_FLOAT => {
            let end = pos + 8;
            if end > data.len() {
                return Err(JsonbError("浮点数被截断".into()));
            }
            let mut buffer = [0u8; 8];
            buffer.copy_from_slice(&data[pos..end]);
            Ok((Value::Float(f64::from_le_bytes(buffer)), end))
        }
        TAG_DECIMAL => {
            let (text, pos) = read_str_body(data, pos)?;
            Ok((Value::Decimal(text), pos))
        }
        TAG_DATETIME => {
            let (text, pos) = read_str_body(data, pos)?;
            Ok((Value::DateTime(text), pos))
        }
        TAG_DATE => {
            let (text, pos) = read_str_body(data, pos)?;
            Ok((Value::Date(text), pos))
        }
        TAG_UUID => {
            let (text, pos) = read_str_body(data, pos)?;
            Ok((Value::Uuid(text), pos))
        }
        TAG_STRING => {
            let (text, pos) = read_str_body(data, pos)?;
            Ok((Value::Str(text), pos))
        }
        TAG_ARRAY => {
            let (count, pos) = read_varint(data, pos)?;
            if count > (data.len() - pos) as u128 {
                return Err(JsonbError("数组元素数量异常".into()));
            }
            let mut items = Vec::with_capacity(count as usize);
            let mut cursor = pos;
            for _ in 0..count {
                let (item, next) = decode(data, cursor, depth + 1)?;
                items.push(item);
                cursor = next;
            }
            Ok((Value::Array(items), cursor))
        }
        TAG_OBJECT => {
            let (count, pos) = read_varint(data, pos)?;
            if count > (data.len() - pos) as u128 {
                return Err(JsonbError("对象键数量异常".into()));
            }
            let mut map = Vec::with_capacity(count as usize);
            let mut cursor = pos;
            for _ in 0..count {
                let (key, next) = read_str_body(data, cursor)?;
                let (item, after) = decode(data, next, depth + 1)?;
                map.push((key, item));
                cursor = after;
            }
            Ok((Value::Object(map), cursor))
        }
        other => Err(JsonbError(format!("未知 JSONB 标签：0x{other:02x}"))),
    }
}

/// 编码为 JSONB 字节。
pub fn dumps(value: &Value) -> Result<Vec<u8>, JsonbError> {
    let mut out = Vec::new();
    encode(value, &mut out, 0)?;
    Ok(out)
}

/// 解码 JSONB 字节；要求恰好消费完整输入。
pub fn loads(data: &[u8]) -> Result<Value, JsonbError> {
    let (value, pos) = decode(data, 0, 0)?;
    if pos != data.len() {
        return Err(JsonbError(format!(
            "JSONB 尾部存在多余字节：{}",
            data.len() - pos
        )));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(value: Value) {
        let encoded = dumps(&value).expect("编码失败");
        let decoded = loads(&encoded).expect("解码失败");
        assert_eq!(value, decoded);
    }

    #[test]
    fn 基础类型往返() {
        roundtrip(Value::Null);
        roundtrip(Value::Bool(true));
        roundtrip(Value::Bool(false));
        roundtrip(Value::Int(0));
        roundtrip(Value::Int(-1));
        roundtrip(Value::Int(1));
        roundtrip(Value::Int(i128::MAX));
        roundtrip(Value::Int(i128::MIN));
        roundtrip(Value::Float(3.141592653589793));
        roundtrip(Value::str("hello 世界"));
        roundtrip(Value::Decimal("1234.5678".into()));
        roundtrip(Value::DateTime("2026-12-13T10:20:30".into()));
        roundtrip(Value::Date("2026-12-13".into()));
        roundtrip(Value::Uuid("6f1a8f2e-1f0f-4b3a-9c11-2d3b4c5d6e7f".into()));
    }

    #[test]
    fn 嵌套结构往返并保留键顺序() {
        let value = Value::object([
            ("name", Value::str("张伟")),
            ("age", Value::Int(32)),
            (
                "tags",
                Value::Array(vec![Value::str("rust"), Value::str("db")]),
            ),
            (
                "profile",
                Value::object([("city", Value::str("上海")), ("remote", Value::Bool(true))]),
            ),
        ]);
        let encoded = dumps(&value).unwrap();
        let decoded = loads(&encoded).unwrap();
        assert_eq!(value, decoded);
        assert_eq!(encoded[0], TAG_OBJECT);
    }

    #[test]
    fn 顶层标签与框架字节() {
        assert_eq!(dumps(&Value::Null).unwrap(), vec![TAG_NULL]);
        assert_eq!(dumps(&Value::Int(0)).unwrap(), vec![TAG_INT, 0x00]);
        assert_eq!(dumps(&Value::Int(-1)).unwrap(), vec![TAG_INT, 0x01]);
        assert_eq!(dumps(&Value::Int(1)).unwrap(), vec![TAG_INT, 0x02]);
        assert_eq!(dumps(&Value::str("")).unwrap(), vec![TAG_STRING, 0x00]);
    }

    #[test]
    fn 拒绝尾部多余字节() {
        let mut encoded = dumps(&Value::Int(7)).unwrap();
        encoded.push(0xAA);
        assert!(loads(&encoded).is_err());
    }

    #[test]
    fn 拒绝截断输入() {
        let encoded = dumps(&Value::str("abcdef")).unwrap();
        assert!(loads(&encoded[..encoded.len() - 1]).is_err());
    }

    #[test]
    fn 拒绝未知标签() {
        assert!(loads(&[0x7F]).is_err());
    }

    #[test]
    fn 深度限制() {
        let mut value = Value::Int(1);
        for _ in 0..300 {
            value = Value::Array(vec![value]);
        }
        assert!(dumps(&value).is_err());
    }
}
