"""不可变 Segment 文件格式。

布局：

    [header]
      b"JDBSEG1" + u16 version

    [record]...
      u32 body_len
      u32 crc32(body)
      body:
        u8  flags         1=put, 2=tombstone
        u64 seq           commit lsn
        u32 coll_len + coll(utf-8)
        u32 id_len   + id(utf-8)
        u32 data_len + data(jsonb)

    [footer]
      b"JDBIDX1" + u16 version + u32 count
      count * (u32 coll_len + coll, u32 id_len + id,
               u64 offset, u32 length, u64 seq, u8 flags)
      u32 crc32(footer_body)
      u32 footer_body_len

Segment 写完即不可变；footer 的索引用于按 key 直接定位记录，
打开数据库时只加载 footer 元数据，不读取文档正文。
"""

from __future__ import annotations

import os
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .errors import SegmentCorruptionError
from .files import atomic_replace

SEGMENT_MAGIC = b"JDBSEG1"
FOOTER_MAGIC = b"JDBIDX1"
FORMAT_VERSION = 1

FLAG_PUT = 1
FLAG_TOMBSTONE = 2

_HEADER = SEGMENT_MAGIC + struct.pack("<H", FORMAT_VERSION)
_MAX_RECORD = 512 * 1024 * 1024


@dataclass(frozen=True)
class SegmentEntry:
    offset: int
    length: int
    seq: int
    flags: int


def _encode_name(value: str) -> bytes:
    return str(value).encode("utf-8", "surrogatepass")


def _decode_name(value: bytes, what: str) -> str:
    try:
        return value.decode("utf-8", "surrogatepass")
    except UnicodeDecodeError as error:
        raise SegmentCorruptionError(f"非法 {what} UTF-8：{error}") from error


def _record_body(collection: str, doc_id: str, seq: int, flags: int, data: bytes) -> bytes:
    coll = _encode_name(collection)
    ident = _encode_name(doc_id)
    return (
        struct.pack("<BQ", flags, seq)
        + struct.pack("<I", len(coll))
        + coll
        + struct.pack("<I", len(ident))
        + ident
        + struct.pack("<I", len(data))
        + data
    )


class SegmentWriter:
    def __init__(self, temp_path: Path, final_path: Path) -> None:
        self.temp_path = Path(temp_path)
        self.final_path = Path(final_path)
        self._handle = open(self.temp_path, "wb")
        self._entries: dict[tuple[str, str], SegmentEntry] = {}
        self._handle.write(_HEADER)
        self._closed = False

    def add(self, collection: str, doc_id: str, seq: int, flags: int, data: bytes = b"") -> SegmentEntry:
        body = _record_body(collection, doc_id, seq, flags, data)
        if len(body) > _MAX_RECORD:
            raise ValueError("单条记录过大")
        record = struct.pack("<II", len(body), zlib.crc32(body) & 0xFFFFFFFF) + body
        offset = self._handle.tell()
        self._handle.write(record)
        entry = SegmentEntry(offset=offset, length=len(record), seq=seq, flags=flags)
        self._entries[(collection, doc_id)] = entry
        return entry

    def finish(self) -> dict[tuple[str, str], SegmentEntry]:
        if self._closed:
            raise RuntimeError("SegmentWriter 已关闭")
        footer = bytearray()
        footer += FOOTER_MAGIC
        footer += struct.pack("<HI", FORMAT_VERSION, len(self._entries))
        for (collection, doc_id), entry in self._entries.items():
            coll = _encode_name(collection)
            ident = _encode_name(doc_id)
            footer += struct.pack("<I", len(coll)) + coll
            footer += struct.pack("<I", len(ident)) + ident
            footer += struct.pack("<QIQB", entry.offset, entry.length, entry.seq, entry.flags)
        footer_bytes = bytes(footer)
        self._handle.write(footer_bytes)
        self._handle.write(struct.pack("<II", zlib.crc32(footer_bytes) & 0xFFFFFFFF, len(footer_bytes)))
        self._handle.flush()
        os.fsync(self._handle.fileno())
        self._handle.close()
        self._closed = True
        atomic_replace(self.temp_path, self.final_path)
        return dict(self._entries)

    def abort(self) -> None:
        if not self._closed:
            try:
                self._handle.close()
            except OSError:
                pass
            self._closed = True
        try:
            self.temp_path.unlink(missing_ok=True)
        except OSError:
            pass


class Segment:
    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._handle = open(self.path, "rb")
        self._file_size = os.fstat(self._handle.fileno()).st_size
        self.entries: dict[tuple[str, str], SegmentEntry] = {}
        self._load()

    def _read_exact(self, size: int) -> bytes:
        data = self._handle.read(size)
        if len(data) != size:
            raise SegmentCorruptionError(f"Segment 文件被截断：{self.path}")
        return data

    def _load(self) -> None:
        if self._file_size < len(_HEADER) + 8:
            raise SegmentCorruptionError(f"Segment 文件过小：{self.path}")
        self._handle.seek(0)
        if self._read_exact(len(_HEADER)) != _HEADER:
            raise SegmentCorruptionError(f"Segment 头无效：{self.path}")

        self._handle.seek(self._file_size - 8)
        footer_crc, footer_len = struct.unpack("<II", self._read_exact(8))
        footer_start = self._file_size - 8 - footer_len
        if footer_start < len(_HEADER) or footer_len > self._file_size:
            raise SegmentCorruptionError(f"Segment footer 长度无效：{self.path}")
        self._handle.seek(footer_start)
        footer = self._read_exact(footer_len)
        if zlib.crc32(footer) & 0xFFFFFFFF != footer_crc:
            raise SegmentCorruptionError(f"Segment footer CRC 校验失败：{self.path}")
        if not footer.startswith(FOOTER_MAGIC):
            raise SegmentCorruptionError(f"Segment footer 标记无效：{self.path}")

        pos = len(FOOTER_MAGIC)
        version, count = struct.unpack_from("<HI", footer, pos)
        pos += 6
        if version != FORMAT_VERSION:
            raise SegmentCorruptionError(f"不支持的 Segment 版本：{version}")
        if count > (len(footer) // 21) + 1:
            raise SegmentCorruptionError("Segment footer 条目数量异常")
        entries: dict[tuple[str, str], SegmentEntry] = {}
        for _ in range(count):
            if pos + 4 > len(footer):
                raise SegmentCorruptionError("Segment footer 条目被截断")
            coll_len = struct.unpack_from("<I", footer, pos)[0]
            pos += 4
            if coll_len > len(footer) - pos:
                raise SegmentCorruptionError("Segment footer collection 越界")
            coll = _decode_name(footer[pos : pos + coll_len], "collection")
            pos += coll_len
            if pos + 4 > len(footer):
                raise SegmentCorruptionError("Segment footer 条目被截断")
            id_len = struct.unpack_from("<I", footer, pos)[0]
            pos += 4
            if id_len > len(footer) - pos:
                raise SegmentCorruptionError("Segment footer doc_id 越界")
            doc_id = _decode_name(footer[pos : pos + id_len], "doc_id")
            pos += id_len
            if pos + 8 + 4 + 8 + 1 > len(footer):
                raise SegmentCorruptionError("Segment footer 条目被截断")
            offset, length, seq, flags = struct.unpack_from("<QIQB", footer, pos)
            pos += 21
            if offset < len(_HEADER) or offset + length > footer_start:
                raise SegmentCorruptionError("Segment 条目偏移越界")
            entries[(coll, doc_id)] = SegmentEntry(offset, length, seq, flags)
        if pos != len(footer):
            raise SegmentCorruptionError("Segment footer 尾部存在多余字节")
        self.entries = entries

    def read_document(self, collection: str, doc_id: str, entry: SegmentEntry) -> Optional[bytes]:
        if entry.flags == FLAG_TOMBSTONE:
            return None
        if entry.length < 8:
            raise SegmentCorruptionError("Segment 记录长度无效")
        self._handle.seek(entry.offset)
        total_len, crc = struct.unpack("<II", self._read_exact(8))
        if total_len > _MAX_RECORD or 8 + total_len > self._file_size:
            raise SegmentCorruptionError("Segment 记录长度越界")
        body = self._read_exact(total_len)
        if zlib.crc32(body) & 0xFFFFFFFF != crc:
            raise SegmentCorruptionError("Segment 记录 CRC 校验失败")
        pos = 0
        if len(body) < 13:
            raise SegmentCorruptionError("Segment 记录过短")
        flags, seq = struct.unpack_from("<BQ", body, pos)
        pos += 9
        if pos + 4 > len(body):
            raise SegmentCorruptionError("Segment 记录被截断")
        coll_len = struct.unpack_from("<I", body, pos)[0]
        pos += 4
        if coll_len > len(body) - pos:
            raise SegmentCorruptionError("Segment collection 长度越界")
        stored_coll = _decode_name(body[pos : pos + coll_len], "collection")
        pos += coll_len
        if pos + 4 > len(body):
            raise SegmentCorruptionError("Segment 记录被截断")
        id_len = struct.unpack_from("<I", body, pos)[0]
        pos += 4
        if id_len > len(body) - pos:
            raise SegmentCorruptionError("Segment doc_id 长度越界")
        stored_id = _decode_name(body[pos : pos + id_len], "doc_id")
        pos += id_len
        if pos + 4 > len(body):
            raise SegmentCorruptionError("Segment 记录被截断")
        data_len = struct.unpack_from("<I", body, pos)[0]
        pos += 4
        if data_len > len(body) - pos:
            raise SegmentCorruptionError("Segment data 长度越界")
        data = body[pos : pos + data_len]
        if pos + data_len != len(body):
            raise SegmentCorruptionError("Segment 记录长度不一致")
        if (stored_coll, stored_id, seq, flags) != (
            collection,
            doc_id,
            entry.seq,
            entry.flags,
        ):
            raise SegmentCorruptionError("Segment 索引与记录元数据不一致")
        return data if flags == FLAG_PUT else None

    def close(self) -> None:
        try:
            self._handle.close()
        except OSError:
            pass
