"""JSONB：保留 JSON 语义的二进制编码。

v0.1 格式（小端）：

    NULL      0x00
    FALSE     0x01
    TRUE      0x02
    INT       0x03 + zigzag varint
    FLOAT     0x04 + 8 字节 IEEE754
    STRING    0x05 + varint 长度 + UTF-8
    ARRAY     0x06 + varint 元素数 + 元素...
    OBJECT    0x07 + varint 键数 + (varint 键长度 + UTF-8 键 + 值)...

对象键只写长度和字节，不重复写 STRING 类型标记；所有字符串统一 UTF-8。
以后可以在不破坏现有标签的前提下增加 DECIMAL / DATE / BINARY 等扩展类型。
"""

from __future__ import annotations

import datetime as _datetime
import struct
import sys
import uuid as _uuid
from decimal import Decimal
from typing import Any

TAG_NULL = 0x00
TAG_FALSE = 0x01
TAG_TRUE = 0x02
TAG_INT = 0x03
TAG_FLOAT = 0x04
TAG_STRING = 0x05
TAG_ARRAY = 0x06
TAG_OBJECT = 0x07
TAG_DECIMAL = 0x08
TAG_DATETIME = 0x09
TAG_DATE = 0x0A
TAG_UUID = 0x0B

MAX_DEPTH = 256
_MAX_VARINT_BITS = 1_000_000


class JSONBError(ValueError):
    pass


def _varint(value: int, out: bytearray) -> None:
    if value < 0:
        raise JSONBError("varint 不能为负数")
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)


def _read_varint(data: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while True:
        if pos >= len(data):
            raise JSONBError("varint 被截断")
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7
        if shift > _MAX_VARINT_BITS:
            raise JSONBError("varint 过长")


def _zigzag(value: int) -> int:
    return value * 2 if value >= 0 else -value * 2 - 1


def _unzigzag(value: int) -> int:
    return value // 2 if value % 2 == 0 else -(value // 2) - 1


def _write_str_body(value: str, out: bytearray) -> None:
    try:
        raw = value.encode("utf-8", "surrogatepass")
    except UnicodeEncodeError as error:
        raise JSONBError(f"字符串无法编码为 UTF-8：{error}") from error
    _varint(len(raw), out)
    out.extend(raw)


def _read_str_body(data: bytes, pos: int) -> tuple[str, int]:
    length, pos = _read_varint(data, pos)
    end = pos + length
    if end > len(data):
        raise JSONBError("字符串被截断")
    try:
        value = data[pos:end].decode("utf-8", "surrogatepass")
    except UnicodeDecodeError as error:
        raise JSONBError(f"非法 UTF-8 字符串：{error}") from error
    return value, end


def _encode(value: Any, out: bytearray, depth: int) -> None:
    if depth > MAX_DEPTH:
        raise JSONBError("JSON 嵌套过深")
    if value is None:
        out.append(TAG_NULL)
    elif value is True:
        out.append(TAG_TRUE)
    elif value is False:
        out.append(TAG_FALSE)
    elif isinstance(value, int):
        out.append(TAG_INT)
        _varint(_zigzag(value), out)
    elif isinstance(value, float):
        out.append(TAG_FLOAT)
        out.extend(struct.pack("<d", value))
    elif isinstance(value, Decimal):
        out.append(TAG_DECIMAL)
        _write_str_body(str(value), out)
    elif isinstance(value, _datetime.datetime):
        out.append(TAG_DATETIME)
        _write_str_body(value.isoformat(), out)
    elif isinstance(value, _datetime.date):
        out.append(TAG_DATE)
        _write_str_body(value.isoformat(), out)
    elif isinstance(value, _uuid.UUID):
        out.append(TAG_UUID)
        _write_str_body(str(value), out)
    elif isinstance(value, str):
        out.append(TAG_STRING)
        _write_str_body(value, out)
    elif isinstance(value, (list, tuple)):
        out.append(TAG_ARRAY)
        _varint(len(value), out)
        for item in value:
            _encode(item, out, depth + 1)
    elif isinstance(value, dict):
        out.append(TAG_OBJECT)
        _varint(len(value), out)
        for key, item in value.items():
            if not isinstance(key, str):
                raise JSONBError(f"对象键必须是字符串，实际为 {type(key).__name__}")
            _write_str_body(key, out)
            _encode(item, out, depth + 1)
    else:
        raise JSONBError(f"不支持的 JSON 值类型：{type(value).__name__}")


def _decode(data: bytes, pos: int, depth: int) -> tuple[Any, int]:
    if depth > MAX_DEPTH:
        raise JSONBError("JSON 嵌套过深")
    if pos >= len(data):
        raise JSONBError("JSONB 数据被截断")
    tag = data[pos]
    pos += 1
    if tag == TAG_NULL:
        return None, pos
    if tag == TAG_FALSE:
        return False, pos
    if tag == TAG_TRUE:
        return True, pos
    if tag == TAG_INT:
        raw, pos = _read_varint(data, pos)
        return _unzigzag(raw), pos
    if tag == TAG_FLOAT:
        end = pos + 8
        if end > len(data):
            raise JSONBError("浮点数被截断")
        return struct.unpack("<d", data[pos:end])[0], end
    if tag == TAG_DECIMAL:
        raw, pos = _read_str_body(data, pos)
        try:
            return Decimal(raw), pos
        except Exception as error:
            raise JSONBError(f"非法 Decimal：{error}") from error
    if tag == TAG_DATETIME:
        raw, pos = _read_str_body(data, pos)
        try:
            return _datetime.datetime.fromisoformat(raw), pos
        except Exception as error:
            raise JSONBError(f"非法 datetime：{error}") from error
    if tag == TAG_DATE:
        raw, pos = _read_str_body(data, pos)
        try:
            return _datetime.date.fromisoformat(raw), pos
        except Exception as error:
            raise JSONBError(f"非法 date：{error}") from error
    if tag == TAG_UUID:
        raw, pos = _read_str_body(data, pos)
        try:
            return _uuid.UUID(raw), pos
        except Exception as error:
            raise JSONBError(f"非法 UUID：{error}") from error
    if tag == TAG_STRING:
        return _read_str_body(data, pos)
    if tag == TAG_ARRAY:
        count, pos = _read_varint(data, pos)
        if count > len(data) - pos:
            raise JSONBError("数组元素数量异常")
        items = []
        for _ in range(count):
            item, pos = _decode(data, pos, depth + 1)
            items.append(item)
        return items, pos
    if tag == TAG_OBJECT:
        count, pos = _read_varint(data, pos)
        if count > len(data) - pos:
            raise JSONBError("对象键数量异常")
        obj = {}
        for _ in range(count):
            key, pos = _read_str_body(data, pos)
            value, pos = _decode(data, pos, depth + 1)
            obj[key] = value
        return obj, pos
    raise JSONBError(f"未知 JSONB 标签：0x{tag:02x}")


def dumps(value: Any) -> bytes:
    out = bytearray()
    _encode(value, out, 0)
    return bytes(out)


def loads(data: bytes) -> Any:
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise JSONBError("JSONB 输入必须是 bytes")
    raw = bytes(data)
    value, pos = _decode(raw, 0, 0)
    if pos != len(raw):
        raise JSONBError(f"JSONB 尾部存在多余字节：{len(raw) - pos}")
    return value


def estimate_size(value: Any, depth: int = 0) -> int:
    """估算 Python 对象常驻内存，用于有界缓存而不是精确计量。"""
    if depth > MAX_DEPTH:
        return 64
    if value is None or isinstance(value, bool):
        return 16
    if isinstance(value, int):
        return 32
    if isinstance(value, float):
        return 24
    if isinstance(value, Decimal):
        return 32 + sys.getsizeof(str(value))
    if isinstance(value, (_datetime.datetime, _datetime.date)):
        return 48
    if isinstance(value, _uuid.UUID):
        return 64
    if isinstance(value, str):
        return sys.getsizeof(value)
    if isinstance(value, (bytes, bytearray)):
        return sys.getsizeof(value)
    if isinstance(value, (list, tuple)):
        return sys.getsizeof(value) + sum(estimate_size(item, depth + 1) for item in value)
    if isinstance(value, dict):
        return sys.getsizeof(value) + sum(
            estimate_size(key, depth + 1) + estimate_size(item, depth + 1) for key, item in value.items()
        )
    return sys.getsizeof(value)
