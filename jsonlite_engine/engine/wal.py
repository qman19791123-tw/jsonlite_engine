"""预写日志（WAL）。

文件布局：

    b"JDBWAL1" + u16 version
    record*
      u32 payload_len
      u32 crc32(payload)
      payload:
        u64 txid
        u8  op            1=put, 2=delete, 3=commit
        u32 coll_len + coll(utf-8)
        u32 id_len   + id(utf-8)
        u32 data_len + data(jsonb)

一个事务的 ops 会连续写入，最后写一条 commit 记录。恢复时只有看到同 txid
的 commit 记录才应用；文件末尾不完整记录会安全忽略。
"""

from __future__ import annotations

import os
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from .errors import WALCorruptionError
from .files import atomic_replace

WAL_MAGIC = b"JDBWAL1"
FORMAT_VERSION = 1
_HEADER = WAL_MAGIC + struct.pack("<H", FORMAT_VERSION)
WAL_HEADER_SIZE = len(_HEADER)

OP_PUT = 1
OP_DELETE = 2
OP_COMMIT = 3

_MAX_RECORD = 512 * 1024 * 1024


@dataclass(frozen=True)
class WALOp:
    kind: int
    collection: str
    doc_id: str
    data: bytes


def _encode_name(value: str) -> bytes:
    return str(value).encode("utf-8", "surrogatepass")


def _decode_name(value: bytes, what: str) -> str:
    try:
        return value.decode("utf-8", "surrogatepass")
    except UnicodeDecodeError as error:
        raise WALCorruptionError(f"非法 {what} UTF-8：{error}") from error


class WALWriter:
    def __init__(self, path: Path, handle) -> None:
        self.path = Path(path)
        self._handle = handle
        self._closed = False

    @classmethod
    def create(cls, path: Path) -> "WALWriter":
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(path.name + ".tmp")
        try:
            handle = open(temp, "wb")
            handle.write(_HEADER)
            handle.flush()
            os.fsync(handle.fileno())
            handle.close()
            atomic_replace(temp, path)
        except BaseException:
            try:
                temp.unlink(missing_ok=True)
            except OSError:
                pass
            raise
        handle = open(path, "r+b")
        handle.seek(0, os.SEEK_END)
        return cls(path, handle)

    @classmethod
    def open(cls, path: Path) -> "WALWriter":
        path = Path(path)
        if not path.exists():
            return cls.create(path)
        handle = open(path, "r+b")
        handle.seek(0)
        header = handle.read(len(_HEADER))
        if header != _HEADER:
            handle.close()
            raise WALCorruptionError(f"WAL 头无效：{path}")
        handle.seek(0, os.SEEK_END)
        return cls(path, handle)

    def append_transaction(self, txid: int, ops: Iterable[WALOp], sync: bool = True) -> int:
        if self._closed:
            raise RuntimeError("WALWriter 已关闭")
        buffer = bytearray()
        for op in ops:
            payload = bytearray()
            payload += struct.pack("<Q", txid)
            payload.append(op.kind)
            coll = _encode_name(op.collection)
            ident = _encode_name(op.doc_id)
            payload += struct.pack("<I", len(coll)) + coll
            payload += struct.pack("<I", len(ident)) + ident
            payload += struct.pack("<I", len(op.data)) + op.data
            if len(payload) > _MAX_RECORD:
                raise ValueError("WAL 单条记录过大")
            raw = bytes(payload)
            buffer += struct.pack("<II", len(raw), zlib.crc32(raw) & 0xFFFFFFFF)
            buffer += raw
        commit = bytearray()
        commit += struct.pack("<Q", txid)
        commit.append(OP_COMMIT)
        commit += struct.pack("<III", 0, 0, 0)
        raw_commit = bytes(commit)
        buffer += struct.pack("<II", len(raw_commit), zlib.crc32(raw_commit) & 0xFFFFFFFF)
        buffer += raw_commit
        self._handle.write(buffer)
        self._handle.flush()
        if sync:
            os.fsync(self._handle.fileno())
        return len(buffer)

    def sync(self) -> None:
        if not self._closed:
            self._handle.flush()
            os.fsync(self._handle.fileno())

    def close(self) -> None:
        if self._closed:
            return
        try:
            self._handle.flush()
            os.fsync(self._handle.fileno())
        except OSError:
            pass
        try:
            self._handle.close()
        except OSError:
            pass
        self._closed = True


def read_wal(path: Path, after_txid: int = 0) -> tuple[list[tuple[int, list[WALOp]]], int, int]:
    """读取完整提交的事务。

    返回 (transactions, max_txid, valid_end)。文件尾部不完整记录会被忽略，
    valid_end 指向最后一条完整记录之后；调用方可据此截断 WAL 再追加。
    中间记录 CRC 错误则抛异常，避免静默丢已提交事务。
    """
    path = Path(path)
    if not path.exists():
        return [], 0, len(_HEADER)
    with open(path, "rb") as handle:
        header = handle.read(len(_HEADER))
        if header != _HEADER:
            raise WALCorruptionError(f"WAL 头无效：{path}")
        file_size = os.fstat(handle.fileno()).st_size
        pending: dict[int, list[WALOp]] = {}
        transactions: list[tuple[int, list[WALOp]]] = []
        max_txid = 0
        valid_end = len(_HEADER)
        while True:
            frame = handle.read(8)
            if not frame:
                break
            if len(frame) < 8:
                break
            length, crc = struct.unpack("<II", frame)
            remaining = file_size - handle.tell()
            if length > _MAX_RECORD or length > remaining:
                break
            payload = handle.read(length)
            if len(payload) < length:
                break
            if zlib.crc32(payload) & 0xFFFFFFFF != crc:
                raise WALCorruptionError("WAL 记录 CRC 校验失败")
            if len(payload) < 13:
                raise WALCorruptionError("WAL 记录过短")
            txid = struct.unpack_from("<Q", payload, 0)[0]
            kind = payload[8]
            pos = 9
            if pos + 4 > len(payload):
                raise WALCorruptionError("WAL 记录被截断")
            coll_len = struct.unpack_from("<I", payload, pos)[0]
            pos += 4
            if coll_len > len(payload) - pos:
                raise WALCorruptionError("WAL collection 长度越界")
            coll = _decode_name(payload[pos : pos + coll_len], "collection")
            pos += coll_len
            if pos + 4 > len(payload):
                raise WALCorruptionError("WAL 记录被截断")
            id_len = struct.unpack_from("<I", payload, pos)[0]
            pos += 4
            if id_len > len(payload) - pos:
                raise WALCorruptionError("WAL doc_id 长度越界")
            doc_id = _decode_name(payload[pos : pos + id_len], "doc_id")
            pos += id_len
            if pos + 4 > len(payload):
                raise WALCorruptionError("WAL 记录被截断")
            data_len = struct.unpack_from("<I", payload, pos)[0]
            pos += 4
            if data_len > len(payload) - pos:
                raise WALCorruptionError("WAL data 长度越界")
            data = payload[pos : pos + data_len]
            if pos + data_len != len(payload):
                raise WALCorruptionError("WAL 记录长度不一致")
            max_txid = max(max_txid, txid)
            valid_end = handle.tell()
            if kind == OP_COMMIT:
                ops = pending.pop(txid, [])
                if txid > after_txid and ops:
                    transactions.append((txid, ops))
                continue
            if kind not in (OP_PUT, OP_DELETE):
                raise WALCorruptionError(f"未知 WAL 操作：{kind}")
            pending.setdefault(txid, []).append(WALOp(kind, coll, doc_id, data))
        # 文件末尾没有 commit 的事务按未提交处理，直接丢弃。
        return transactions, max_txid, valid_end
