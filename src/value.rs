//! 引擎的逻辑值类型。
//!
//! 之所以不用 `serde_json::Value`：JSONB 需要保留对象键的插入顺序，
//! 并且要表达 Decimal / DateTime / Date / UUID 这些 JSONB 扩展标签。
//! 因此这里定义独立的 [`Value`]，同时实现 serde 以便与 HTTP 层互通。

use std::fmt;

use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// JSON 逻辑值（对象键保持插入顺序）。
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    /// 整数使用 i128，覆盖 Python 任意整数在工程内的常见范围。
    Int(i128),
    Float(f64),
    /// Decimal 以规范化字符串保存（JSONB 0x08）。
    Decimal(String),
    /// ISO 8601 日期时间字符串（JSONB 0x09）。
    DateTime(String),
    /// ISO 日期字符串（JSONB 0x0A）。
    Date(String),
    /// UUID 字符串（JSONB 0x0B）。
    Uuid(String),
    Str(String),
    Array(Vec<Value>),
    Object(Vec<(String, Value)>),
}

impl Value {
    /// 空对象。
    pub fn empty_object() -> Value {
        Value::Object(Vec::new())
    }

    /// 由键值对构造对象。
    pub fn object<K, V, I>(items: I) -> Value
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<Value>,
    {
        Value::Object(items.into_iter().map(|(k, v)| (k.into(), v.into())).collect())
    }

    /// 便捷构造字符串值。
    pub fn str(value: impl Into<String>) -> Value {
        Value::Str(value.into())
    }

    /// 类型名，用于错误信息。
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::Int(_) => "int",
            Value::Float(_) => "float",
            Value::Decimal(_) => "decimal",
            Value::DateTime(_) => "datetime",
            Value::Date(_) => "date",
            Value::Uuid(_) => "uuid",
            Value::Str(_) => "str",
            Value::Array(_) => "array",
            Value::Object(_) => "object",
        }
    }

    pub fn is_object(&self) -> bool {
        matches!(self, Value::Object(_))
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn as_object(&self) -> Option<&Vec<(String, Value)>> {
        match self {
            Value::Object(map) => Some(map),
            _ => None,
        }
    }

    pub fn as_object_mut(&mut self) -> Option<&mut Vec<(String, Value)>> {
        match self {
            Value::Object(map) => Some(map),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&Vec<Value>> {
        match self {
            Value::Array(items) => Some(items),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s),
            Value::Decimal(s) | Value::DateTime(s) | Value::Date(s) | Value::Uuid(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(v) => i64::try_from(*v).ok(),
            Value::Float(f) if f.fract() == 0.0 => Some(*f as i64),
            _ => None,
        }
    }

    pub fn as_i128(&self) -> Option<i128> {
        match self {
            Value::Int(v) => Some(*v),
            Value::Float(f) if f.fract() == 0.0 => Some(*f as i128),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Int(v) => Some(*v as f64),
            Value::Float(f) => Some(*f),
            Value::Decimal(s) => s.parse::<f64>().ok(),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// 取对象字段。
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Object(map) => map.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// 按路径逐层取字段。
    pub fn get_path(&self, path: &[&str]) -> Option<&Value> {
        let mut current = self;
        for key in path {
            current = current.get(key)?;
        }
        Some(current)
    }

    /// 写入对象字段；已存在则原地替换，保持插入顺序。
    pub fn insert(&mut self, key: impl Into<String>, value: Value) -> Option<Value> {
        let key = key.into();
        match self {
            Value::Object(map) => {
                if let Some(slot) = map.iter_mut().find(|(k, _)| *k == key) {
                    return Some(std::mem::replace(&mut slot.1, value));
                }
                map.push((key, value));
                None
            }
            _ => None,
        }
    }

    /// 删除对象字段。
    pub fn remove(&mut self, key: &str) -> Option<Value> {
        match self {
            Value::Object(map) => {
                let index = map.iter().position(|(k, _)| k == key)?;
                Some(map.remove(index).1)
            }
            _ => None,
        }
    }

    /// 对象字段数量。
    pub fn len(&self) -> usize {
        match self {
            Value::Object(map) => map.len(),
            Value::Array(items) => items.len(),
            Value::Str(s) => s.chars().count(),
            _ => 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 转成 serde_json 值（用于 HTTP 输出）。
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            Value::Null => serde_json::Value::Null,
            Value::Bool(b) => serde_json::Value::Bool(*b),
            Value::Int(v) => {
                // serde_json 的 Number 只保证 i64/u64/f64；超出范围时退化为浮点，
                // 存储层（JSONB）仍然保留完整 i128 精度。
                if let Ok(small) = i64::try_from(*v) {
                    serde_json::Value::Number(small.into())
                } else {
                    serde_json::Number::from_f64(*v as f64)
                        .map(serde_json::Value::Number)
                        .unwrap_or(serde_json::Value::Null)
                }
            }
            Value::Float(f) => serde_json::Number::from_f64(*f)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            Value::Decimal(s) | Value::DateTime(s) | Value::Date(s) | Value::Uuid(s) => {
                serde_json::Value::String(s.clone())
            }
            Value::Str(s) => serde_json::Value::String(s.clone()),
            Value::Array(items) => {
                serde_json::Value::Array(items.iter().map(|item| item.to_json()).collect())
            }
            Value::Object(map) => {
                let mut out = serde_json::Map::new();
                for (key, item) in map {
                    out.insert(key.clone(), item.to_json());
                }
                serde_json::Value::Object(out)
            }
        }
    }

    /// 从 serde_json 值转换（HTTP 输入）。
    pub fn from_json(value: &serde_json::Value) -> Value {
        match value {
            serde_json::Value::Null => Value::Null,
            serde_json::Value::Bool(b) => Value::Bool(*b),
            serde_json::Value::Number(number) => {
                if let Some(v) = number.as_i64() {
                    Value::Int(v as i128)
                } else if let Some(v) = number.as_u64() {
                    Value::Int(v as i128)
                } else if let Some(v) = number.as_f64() {
                    Value::Float(v)
                } else {
                    Value::Null
                }
            }
            serde_json::Value::String(s) => Value::Str(s.clone()),
            serde_json::Value::Array(items) => {
                Value::Array(items.iter().map(Value::from_json).collect())
            }
            serde_json::Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| (k.clone(), Value::from_json(v)))
                    .collect(),
            ),
        }
    }

    /// 估算常驻内存占用，用于有界缓存与 MemTable 计量。
    pub fn estimate_size(&self) -> usize {
        fn walk(value: &Value, depth: usize) -> usize {
            if depth > 256 {
                return 64;
            }
            match value {
                Value::Null | Value::Bool(_) => 16,
                Value::Int(_) => 32,
                Value::Float(_) => 24,
                Value::Decimal(s) => 32 + s.len(),
                Value::DateTime(_) | Value::Date(_) => 48,
                Value::Uuid(_) => 64,
                Value::Str(s) => 49 + s.len(),
                Value::Array(items) => {
                    56 + items.iter().map(|item| walk(item, depth + 1)).sum::<usize>()
                }
                Value::Object(map) => {
                    64 + map
                        .iter()
                        .map(|(k, v)| 49 + k.len() + walk(v, depth + 1))
                        .sum::<usize>()
                }
            }
        }
        walk(self, 0)
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_json())
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Value::Str(value.to_string())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Value::Str(value)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Value::Bool(value)
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Value::Int(value as i128)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Value::Float(value)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(value: Option<T>) -> Self {
        match value {
            Some(inner) => inner.into(),
            None => Value::Null,
        }
    }
}

impl<T: Into<Value>> From<Vec<T>> for Value {
    fn from(items: Vec<T>) -> Self {
        Value::Array(items.into_iter().map(Into::into).collect())
    }
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Value::Null => serializer.serialize_unit(),
            Value::Bool(b) => serializer.serialize_bool(*b),
            Value::Int(v) => {
                if let Ok(small) = i64::try_from(*v) {
                    serializer.serialize_i64(small)
                } else {
                    serializer.serialize_i128(*v)
                }
            }
            Value::Float(f) => serializer.serialize_f64(*f),
            Value::Decimal(s) | Value::DateTime(s) | Value::Date(s) | Value::Uuid(s) => {
                serializer.serialize_str(s)
            }
            Value::Str(s) => serializer.serialize_str(s),
            Value::Array(items) => {
                use serde::ser::SerializeSeq;
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(item)?;
                }
                seq.end()
            }
            Value::Object(map) => {
                use serde::ser::SerializeMap;
                let mut obj = serializer.serialize_map(Some(map.len()))?;
                for (key, item) in map {
                    obj.serialize_entry(key, item)?;
                }
                obj.end()
            }
        }
    }
}

struct ValueVisitor;

impl<'de> Visitor<'de> for ValueVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("任意 JSON 值")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(Value::Int(v as i128))
    }

    fn visit_i128<E>(self, v: i128) -> Result<Value, E> {
        Ok(Value::Int(v))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(Value::Int(v as i128))
    }

    fn visit_u128<E>(self, v: u128) -> Result<Value, E> {
        Ok(Value::Int(v as i128))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(Value::Float(v))
    }

    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::Str(v.to_string()))
    }

    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(Value::Str(v))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(ValueVisitor)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element::<Value>()? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some((key, value)) = map.next_entry::<String, Value>()? {
            items.push((key, value));
        }
        Ok(Value::Object(items))
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(ValueVisitor)
    }
}
