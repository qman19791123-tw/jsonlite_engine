"""JSONLite v0.1 单机存储内核。

特点：
- JSON 逻辑模型 + JSONB 物理格式
- WAL + 崩溃恢复
- 单写者、多文档事务（v0.1 用全局锁串行化）
- Segment 不可变，文档按需读取
- 有界 LRU 文档缓存

v0.1 明确不做：分布式、SQL、JOIN、跨分片事务、MVCC 多版本快照。
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import re
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional

from . import jsonb
from .cache import BlockCache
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
from .files import ProcessLock, atomic_write_text, remove_if_exists
from .segment import (
    FLAG_PUT,
    FLAG_TOMBSTONE,
    Segment,
    SegmentEntry,
    SegmentWriter,
)
from .wal import (
    OP_DELETE,
    OP_PUT,
    WAL_HEADER_SIZE,
    WALOp,
    WALWriter,
    read_wal,
)

MANIFEST_FILE = "manifest.json"
FORMAT_NAME = "jsonlite-engine"
FORMAT_VERSION = 1
SEGMENTS_DIR = "segments"
WAL_DIR = "wal"

_COLLECTION_RE = re.compile(r"^[^\s/\\\x00]{1,64}$")


@dataclass
class _MemEntry:
    seq: int
    document: Any
    tombstone: bool
    size: int


@dataclass(frozen=True)
class _Location:
    seq: int
    segment: Optional[str]
    offset: int
    length: int
    flags: int


@dataclass
class _StagedOp:
    kind: int
    collection: str
    doc_id: str
    payload: bytes
    document: Any
    size: int


class RowLockManager:
    """按文档粒度的行锁，带等待超时和简单死锁检测。"""

    def __init__(self) -> None:
        self._condition = threading.Condition(threading.RLock())
        self._owners: dict[tuple[str, str], str] = {}
        self._tx_locks: dict[str, set[tuple[str, str]]] = {}
        self._waiting: dict[str, tuple[str, str]] = {}

    def acquire(self, token: str, key: tuple[str, str], timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        with self._condition:
            while True:
                owner = self._owners.get(key)
                if owner is None or owner == token:
                    self._owners[key] = token
                    self._tx_locks.setdefault(token, set()).add(key)
                    return
                self._waiting[token] = key
                if self._would_deadlock(token):
                    self._waiting.pop(token, None)
                    raise DeadlockError(f"检测到死锁：{key!r}")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._waiting.pop(token, None)
                    raise TransactionError(f"行锁等待超时：{key!r}")
                self._condition.wait(timeout=remaining)

    def _would_deadlock(self, start: str) -> bool:
        seen = set()
        token = start
        while token in self._waiting:
            if token in seen:
                return True
            seen.add(token)
            key = self._waiting[token]
            owner = self._owners.get(key)
            if owner is None:
                return False
            token = owner
        return False

    def release(self, token: str) -> None:
        with self._condition:
            for key in self._tx_locks.pop(token, set()):
                if self._owners.get(key) == token:
                    self._owners.pop(key, None)
            self._waiting.pop(token, None)
            self._condition.notify_all()


class JsonEngine:
    def __init__(
        self,
        root: str | Path,
        *,
        cache_bytes: int = 64 * 1024 * 1024,
        memtable_bytes: int = 8 * 1024 * 1024,
        sync_writes: bool = True,
        max_document_bytes: int = 16 * 1024 * 1024,
        compact_segments: int = 8,
    ) -> None:
        self.root = Path(root).expanduser().resolve()
        self.cache_bytes = max(0, int(cache_bytes))
        self.memtable_bytes = max(1, int(memtable_bytes))
        self.sync_writes = bool(sync_writes)
        self.max_document_bytes = max(1024, int(max_document_bytes))
        self.compact_segments = max(0, int(compact_segments))

        self._lock = threading.RLock()
        self._closed = False
        self._failed = False
        self._segments: dict[str, Segment] = {}
        self._latest: dict[tuple[str, str], _Location] = {}
        self._versions: dict[tuple[str, str], list[tuple[int, Any, bool]]] = {}
        self._row_locks = RowLockManager()
        self._mem: dict[tuple[str, str], _MemEntry] = {}
        self._mem_bytes = 0
        self._active_snapshots = 0
        self._last_seq = 0
        self._next_lsn = 1
        self._collections: set[str] = set()
        self._manifest: dict[str, Any] = {}
        self._wal: Optional[WALWriter] = None
        self._wal_path: Optional[Path] = None
        self._cache = BlockCache(self.cache_bytes)
        self._segment_max_seq = 0

        self.root.mkdir(parents=True, exist_ok=True)
        (self.root / SEGMENTS_DIR).mkdir(parents=True, exist_ok=True)
        (self.root / WAL_DIR).mkdir(parents=True, exist_ok=True)
        self._process_lock = ProcessLock(self.root / ".lock")
        try:
            self._process_lock.acquire()
        except OSError as error:
            raise EngineLockedError(f"数据库已被另一个进程占用：{self.root}") from error
        try:
            self._open()
        except BaseException:
            for segment in self._segments.values():
                segment.close()
            if self._wal is not None:
                self._wal.close()
            self._cache.close()
            self._process_lock.release()
            self._closed = True
            raise

    # ------------------------------------------------------------ 打开/关闭

    def _manifest_path(self) -> Path:
        return self.root / MANIFEST_FILE

    def _rel_path(self, relative: str) -> Path:
        candidate = Path(relative)
        if candidate.is_absolute():
            raise CorruptionError(f"manifest 中不能使用绝对路径：{relative}")
        path = (self.root / candidate).resolve()
        try:
            path.relative_to(self.root)
        except ValueError as error:
            raise CorruptionError(f"manifest 路径越界：{relative}") from error
        return path

    def _new_segment_name(self, seq: int) -> str:
        return f"{SEGMENTS_DIR}/seg-{seq:020d}-{uuid.uuid4().hex[:12]}.jdb"

    def _new_wal_name(self, seq: int) -> str:
        return f"{WAL_DIR}/wal-{seq:020d}-{uuid.uuid4().hex[:12]}.wal"

    def _open(self) -> None:
        manifest_path = self._manifest_path()
        if manifest_path.exists():
            try:
                data = json.loads(manifest_path.read_text(encoding="utf-8"))
            except Exception as error:
                raise CorruptionError(f"manifest 无法读取：{error}") from error
            self._validate_manifest(data)
            self._manifest = data
            self._collections = set(data.get("collections", []))
        else:
            if self._has_data_files():
                raise CorruptionError("manifest.json 缺失，但 segments/wal 中已有数据；拒绝覆盖")
            self._initialize()

        self._load_segments()
        self._recover_wal()

        wal_path = self._rel_path(self._manifest["wal_file"])
        if not wal_path.exists():
            raise CorruptionError(f"当前 WAL 文件不存在：{wal_path}")
        # 截掉崩溃留下的半条记录，避免新写入落在坏尾巴之后。
        valid_end = int(self._manifest.get("_wal_valid_end", 0))
        if valid_end and wal_path.stat().st_size > valid_end:
            with open(wal_path, "r+b") as handle:
                handle.truncate(valid_end)
                handle.flush()
                os.fsync(handle.fileno())
        self._manifest.pop("_wal_valid_end", None)
        self._wal_path = wal_path
        self._wal = WALWriter.open(wal_path)
        self._cleanup_orphans()

        if self._mem_bytes > self.memtable_bytes:
            self._flush_memtable()

    def _has_data_files(self) -> bool:
        for directory in (SEGMENTS_DIR, WAL_DIR):
            path = self.root / directory
            if path.is_dir() and any(p.is_file() for p in path.iterdir()):
                return True
        return False

    def _validate_manifest(self, data: dict) -> None:
        if not isinstance(data, dict):
            raise CorruptionError("manifest 顶层必须是对象")
        if data.get("format") != FORMAT_NAME:
            raise CorruptionError(f"不支持的 manifest 格式：{data.get('format')!r}")
        if int(data.get("version", 0)) != FORMAT_VERSION:
            raise CorruptionError(f"不支持的 manifest 版本：{data.get('version')!r}")
        if not isinstance(data.get("segments"), list):
            raise CorruptionError("manifest.segments 必须是数组")
        if not isinstance(data.get("wal_file"), str) or not data["wal_file"]:
            raise CorruptionError("manifest.wal_file 必须是非空字符串")
        for key in ("checkpoint_lsn", "next_lsn"):
            if not isinstance(data.get(key), int) or data[key] < 0:
                raise CorruptionError(f"manifest.{key} 必须是非负整数")
        if not isinstance(data.get("collections", []), list):
            raise CorruptionError("manifest.collections 必须是数组")

    def _initialize(self) -> None:
        wal_rel = self._new_wal_name(0)
        wal_path = self._rel_path(wal_rel)
        writer = WALWriter.create(wal_path)
        writer.close()
        manifest = {
            "format": FORMAT_NAME,
            "version": FORMAT_VERSION,
            "checkpoint_lsn": 0,
            "next_lsn": 1,
            "segments": [],
            "wal_file": wal_rel,
            "collections": [],
        }
        self._manifest = manifest
        try:
            self._write_manifest(manifest)
        except BaseException:
            remove_if_exists(wal_path)
            raise

    def _write_manifest(self, manifest: dict) -> None:
        data = dict(manifest)
        data["format"] = FORMAT_NAME
        data["version"] = FORMAT_VERSION
        data["checkpoint_lsn"] = int(data.get("checkpoint_lsn", 0))
        data["next_lsn"] = max(int(data.get("next_lsn", 1)), self._next_lsn, 1)
        data["collections"] = sorted(set(data.get("collections", [])) | self._collections)
        data["segments"] = list(data.get("segments", []))
        text = json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
        atomic_write_text(self._manifest_path(), text)
        self._manifest = data

    def _load_segments(self) -> None:
        latest: dict[tuple[str, str], _Location] = {}
        segments: dict[str, Segment] = {}
        for relative in self._manifest.get("segments", []):
            if not isinstance(relative, str):
                raise CorruptionError("manifest.segments 中存在非字符串项")
            path = self._rel_path(relative)
            if not path.exists():
                raise CorruptionError(f"Segment 文件不存在：{path}")
            segment = Segment(path)
            segments[relative] = segment
            for key, entry in segment.entries.items():
                old = latest.get(key)
                if old is None or entry.seq >= old.seq:
                    latest[key] = _Location(entry.seq, relative, entry.offset, entry.length, entry.flags)
                self._segment_max_seq = max(self._segment_max_seq, entry.seq)
        self._segments = segments
        self._latest = latest
        self._versions = {
            key: [(location.seq, location, location.flags == FLAG_TOMBSTONE)]
            for key, location in latest.items()
        }

    def _recover_wal(self) -> None:
        relative = self._manifest["wal_file"]
        path = self._rel_path(relative)
        if not path.exists():
            raise CorruptionError(f"WAL 文件不存在：{path}")
        if path.stat().st_size < WAL_HEADER_SIZE:
            raise CorruptionError(f"WAL 文件过短：{path}")
        checkpoint = int(self._manifest.get("checkpoint_lsn", 0))
        transactions, max_txid, valid_end = read_wal(path, after_txid=checkpoint)
        self._manifest["_wal_valid_end"] = valid_end
        for txid, ops in transactions:
            self._apply_wal_ops(txid, ops)
        self._last_seq = max(self._last_seq, checkpoint)
        self._next_lsn = max(
            int(self._manifest.get("next_lsn", 1)),
            max_txid + 1,
            self._last_seq + 1,
            self._segment_max_seq + 1,
            1,
        )

    def _apply_wal_ops(self, txid: int, ops: Iterable[WALOp]) -> None:
        for op in ops:
            key = (op.collection, op.doc_id)
            if op.kind == OP_PUT:
                try:
                    document = jsonb.loads(op.data)
                except Exception as error:
                    raise CorruptionError(f"WAL 中的 JSONB 损坏：{error}") from error
                if not isinstance(document, dict):
                    raise CorruptionError("WAL 中的文档顶层不是对象")
                self._mem_put(txid, key, document, tombstone=False)
            elif op.kind == OP_DELETE:
                self._mem_put(txid, key, None, tombstone=True)
            else:
                raise CorruptionError(f"未知 WAL 操作：{op.kind}")
        self._last_seq = max(self._last_seq, txid)
        self._next_lsn = max(self._next_lsn, txid + 1)

    def _cleanup_orphans(self) -> None:
        active_segments = set(self._manifest.get("segments", []))
        segments_dir = self.root / SEGMENTS_DIR
        if segments_dir.is_dir():
            for path in segments_dir.iterdir():
                if not path.is_file():
                    continue
                relative = f"{SEGMENTS_DIR}/{path.name}"
                if relative not in active_segments:
                    remove_if_exists(path)
        active_wal = self._wal_path.resolve() if self._wal_path else None
        wal_dir = self.root / WAL_DIR
        if wal_dir.is_dir() and active_wal is not None:
            for path in wal_dir.iterdir():
                if path.is_file() and path.resolve() != active_wal:
                    remove_if_exists(path)

    # ------------------------------------------------------------ 校验/内存

    @staticmethod
    def _validate_collection(collection: str) -> str:
        if not isinstance(collection, str):
            raise ValidationError("collection 必须是字符串")
        if not _COLLECTION_RE.match(collection):
            raise ValidationError("collection 只能包含非空白字符，长度 1-64")
        return collection

    @staticmethod
    def _validate_doc_id(doc_id: str) -> str:
        if not isinstance(doc_id, str):
            raise ValidationError("doc_id 必须是字符串")
        if not doc_id or len(doc_id) > 512 or "\x00" in doc_id:
            raise ValidationError("doc_id 长度必须为 1-512，且不能包含 NUL")
        return doc_id

    def _prepare_document(self, document: Any) -> tuple[Any, bytes, int]:
        if not isinstance(document, dict):
            raise ValidationError("文档顶层必须是 JSON 对象")
        try:
            value = copy.deepcopy(document)
        except Exception as error:
            raise ValidationError(f"文档无法复制：{error}") from error
        try:
            payload = jsonb.dumps(value)
        except Exception as error:
            raise ValidationError(f"文档不是合法 JSON：{error}") from error
        if len(payload) > self.max_document_bytes:
            raise ValidationError(f"文档 JSONB 大小 {len(payload)} 超过上限 {self.max_document_bytes}")
        return value, payload, jsonb.estimate_size(value)

    def _mem_put(
        self,
        txid: int,
        key: tuple[str, str],
        document: Any,
        *,
        tombstone: bool,
        size: Optional[int] = None,
    ) -> None:
        old = self._mem.get(key)
        if old is not None:
            self._mem_bytes -= old.size
        if tombstone:
            entry = _MemEntry(txid, None, True, 0)
            flags = FLAG_TOMBSTONE
        else:
            entry = _MemEntry(
                txid,
                document,
                False,
                jsonb.estimate_size(document) if size is None else size,
            )
            flags = FLAG_PUT
        self._mem[key] = entry
        self._mem_bytes += entry.size
        self._latest[key] = _Location(txid, None, 0, 0, flags)
        self._versions.setdefault(key, []).append((txid, None if tombstone else document, tombstone))
        self._collections.add(key[0])

    def _apply_commit(self, txid: int, ops: Iterable[_StagedOp]) -> None:
        for op in ops:
            key = (op.collection, op.doc_id)
            if op.kind == OP_PUT:
                self._mem_put(txid, key, op.document, tombstone=False, size=op.size)
            else:
                self._mem_put(txid, key, None, tombstone=True)
        self._last_seq = max(self._last_seq, txid)
        self._next_lsn = max(self._next_lsn, txid + 1)

    # ------------------------------------------------------------ 读取

    def _read_doc_locked(self, key: tuple[str, str]) -> Optional[dict]:
        location = self._latest.get(key)
        if location is None or location.flags == FLAG_TOMBSTONE:
            return None
        if location.segment is None:
            entry = self._mem.get(key)
            if entry is None or entry.tombstone:
                return None
            return entry.document
        return self._read_location(key, location)

    def _read_location(self, key: tuple[str, str], location: _Location) -> Optional[dict]:
        cache_key = (location.segment, location.offset, location.seq)
        cached = self._cache.get(cache_key)
        if cached is not None:
            return cached
        segment = self._segments.get(location.segment)
        if segment is None:
            raise CorruptionError(f"Segment 未加载：{location.segment}")
        entry = SegmentEntry(location.offset, location.length, location.seq, location.flags)
        data = segment.read_document(key[0], key[1], entry)
        if data is None:
            return None
        try:
            document = jsonb.loads(data)
        except Exception as error:
            raise CorruptionError(f"Segment 中 JSONB 损坏：{error}") from error
        if not isinstance(document, dict):
            raise CorruptionError("Segment 中文档顶层不是对象")
        self._cache.put(cache_key, document, jsonb.estimate_size(document))
        return document

    def _read_doc_at(self, key: tuple[str, str], snapshot_seq: int) -> Optional[dict]:
        versions = self._versions.get(key, [])
        chosen = None
        for seq, source, tombstone in versions:
            if seq <= snapshot_seq:
                chosen = (source, tombstone)
            else:
                break
        if chosen is None or chosen[1]:
            return None
        source = chosen[0]
        if source is None:
            return None
        if isinstance(source, _Location):
            if source.segment is None:
                entry = self._mem.get(key)
                return entry.document if entry is not None and not entry.tombstone else None
            return self._read_location(key, source)
        return source

    def snapshot(self) -> "Snapshot":
        with self._lock:
            self._check_open()
            self._active_snapshots += 1
            return Snapshot(self, self._last_seq)

    def _close_snapshot(self) -> None:
        with self._lock:
            self._active_snapshots = max(0, self._active_snapshots - 1)
            self._trim_versions_if_idle()

    def _trim_versions_if_idle(self) -> None:
        if self._active_snapshots != 0:
            return
        trimmed: dict[tuple[str, str], list[tuple[int, Any, bool]]] = {}
        for key, location in self._latest.items():
            if location.segment is None:
                entry = self._mem.get(key)
                if entry is None:
                    continue
                trimmed[key] = [(location.seq, entry.document, entry.tombstone)]
            else:
                trimmed[key] = [(location.seq, location, location.flags == FLAG_TOMBSTONE)]
        self._versions = trimmed

    def _check_open(self) -> None:
        if self._closed:
            raise EngineClosedError("引擎已关闭")
        if self._failed:
            raise EngineError("引擎处于失败状态，请重新打开数据库")

    def get(self, collection: str, doc_id: str) -> Optional[dict]:
        collection = self._validate_collection(collection)
        doc_id = self._validate_doc_id(doc_id)
        with self._lock:
            self._check_open()
            document = self._read_doc_locked((collection, doc_id))
            return copy.deepcopy(document) if document is not None else None

    def exists(self, collection: str, doc_id: str) -> bool:
        collection = self._validate_collection(collection)
        doc_id = self._validate_doc_id(doc_id)
        with self._lock:
            self._check_open()
            location = self._latest.get((collection, doc_id))
            return location is not None and location.flags != FLAG_TOMBSTONE

    def scan(self, collection: str, *, limit: int = 100, offset: int = 0) -> list[tuple[str, dict]]:
        collection = self._validate_collection(collection)
        limit = max(0, int(limit))
        offset = max(0, int(offset))
        if limit > 10_000:
            raise ValidationError("scan limit 不能超过 10000，避免一次加载过多文档")
        if limit == 0:
            return []
        result: list[tuple[str, dict]] = []
        with self._lock:
            self._check_open()
            skipped = 0
            for (coll, doc_id), location in list(self._latest.items()):
                if coll != collection or location.flags == FLAG_TOMBSTONE:
                    continue
                if skipped < offset:
                    skipped += 1
                    continue
                if len(result) >= limit:
                    break
                document = self._read_doc_locked((coll, doc_id))
                if document is not None:
                    result.append((doc_id, copy.deepcopy(document)))
        return result

    def count(self, collection: str) -> int:
        collection = self._validate_collection(collection)
        with self._lock:
            self._check_open()
            return sum(
                1
                for (coll, _doc_id), location in self._latest.items()
                if coll == collection and location.flags != FLAG_TOMBSTONE
            )

    def collection_version(self, collection: str) -> int:
        """集合当前版本：所有文档提交序号的最大值。"""
        collection = self._validate_collection(collection)
        with self._lock:
            self._check_open()
            return max(
                (location.seq for (coll, _doc_id), location in self._latest.items() if coll == collection),
                default=0,
            )

    def collection_digest(self, collection: str) -> str:
        """集合元数据摘要，用于判断索引快照是否过期。

        同时包含 ID、版本和 tombstone 标记，避免“最大序号回落”导致误判。
        """
        collection = self._validate_collection(collection)
        digest = hashlib.blake2b(digest_size=16)
        with self._lock:
            self._check_open()
            for (coll, doc_id), location in self._latest.items():
                if coll != collection:
                    continue
                digest.update(doc_id.encode("utf-8", "surrogatepass"))
                digest.update(b"\0")
                digest.update(str(location.seq).encode("ascii"))
                digest.update(b"\0")
                digest.update(str(location.flags).encode("ascii"))
                digest.update(b"\n")
        return digest.hexdigest()

    def doc_ids(self, collection: str) -> list[str]:
        """只返回集合中的文档 ID，不解码正文。"""
        collection = self._validate_collection(collection)
        with self._lock:
            self._check_open()
            return [
                doc_id
                for (coll, doc_id), location in self._latest.items()
                if coll == collection and location.flags != FLAG_TOMBSTONE
            ]

    def iter_documents(
        self, collection: str, *, batch_size: int = 1000, copy_result: bool = True
    ) -> Iterator[tuple[str, dict]]:
        """遍历一个集合。

        先在锁内做一次元数据快照，再逐条按需读取文档；不能每批都用
        scan(offset=...) 从头扫元数据，否则大数据量下会退化成 O(n²)。
        copy_result=False 时返回缓存中的文档引用，调用方不能修改。
        """
        collection = self._validate_collection(collection)
        with self._lock:
            self._check_open()
            keys = [
                key
                for key, location in self._latest.items()
                if key[0] == collection and location.flags != FLAG_TOMBSTONE
            ]
        for key in keys:
            with self._lock:
                if self._closed:
                    return
                document = self._read_doc_locked(key)
                if document is None:
                    continue
                result = (key[1], copy.deepcopy(document) if copy_result else document)
            yield result

    # ------------------------------------------------------------ 写入

    def put(self, collection: str, doc_id: str, document: dict) -> dict:
        with self.transaction() as tx:
            tx.put(collection, doc_id, document)
            return tx.get(collection, doc_id)

    def delete(self, collection: str, doc_id: str) -> bool:
        with self.transaction() as tx:
            existed = tx.exists(collection, doc_id)
            if existed:
                tx.delete(collection, doc_id)
            return existed

    def transaction(self) -> "Transaction":
        return Transaction(self)

    def begin(self) -> "Transaction":
        transaction = Transaction(self)
        transaction._acquire()
        return transaction

    # ------------------------------------------------------------ Flush/恢复

    def _maybe_flush(self) -> None:
        if self._mem_bytes > self.memtable_bytes:
            self._flush_memtable()

    def _flush_memtable(self) -> int:
        if not self._mem:
            return 0
        segment_rel = self._new_segment_name(self._last_seq)
        segment_path = self._rel_path(segment_rel)
        temp_path = segment_path.with_name(segment_path.name + ".tmp")
        writer = SegmentWriter(temp_path, segment_path)
        new_wal: Optional[WALWriter] = None
        segment: Optional[Segment] = None
        manifest_written = False
        try:
            for (collection, doc_id), entry in self._mem.items():
                if entry.tombstone:
                    writer.add(collection, doc_id, entry.seq, FLAG_TOMBSTONE, b"")
                else:
                    writer.add(
                        collection,
                        doc_id,
                        entry.seq,
                        FLAG_PUT,
                        jsonb.dumps(entry.document),
                    )
            entries = writer.finish()
            segment = Segment(segment_path)

            checkpoint = max(self._last_seq, self._segment_max_seq)
            new_wal_rel = self._new_wal_name(checkpoint)
            new_wal_path = self._rel_path(new_wal_rel)
            new_wal = WALWriter.create(new_wal_path)
            old_wal_rel = self._manifest["wal_file"]

            manifest = dict(self._manifest)
            manifest["segments"] = [*manifest.get("segments", []), segment_rel]
            manifest["checkpoint_lsn"] = checkpoint
            manifest["wal_file"] = new_wal_rel
            manifest["next_lsn"] = max(self._next_lsn, checkpoint + 1)
            self._write_manifest(manifest)
            manifest_written = True

            self._segments[segment_rel] = segment
            segment = None
            for key, entry in entries.items():
                self._latest[key] = _Location(entry.seq, segment_rel, entry.offset, entry.length, entry.flags)
            old_wal = self._wal
            self._wal = new_wal
            new_wal = None
            if old_wal is not None:
                old_wal.close()
            remove_if_exists(self._rel_path(old_wal_rel))
            self._wal_path = new_wal_path
            self._mem.clear()
            self._mem_bytes = 0
            if self._active_snapshots == 0:
                self._versions = {
                    key: [(location.seq, location, location.flags == FLAG_TOMBSTONE)]
                    for key, location in self._latest.items()
                }
            self._segment_max_seq = max(self._segment_max_seq, checkpoint)
            result = len(entries)
            self._maybe_compact()
            return result
        except BaseException:
            if not manifest_written:
                if new_wal is not None:
                    new_wal.close()
                    remove_if_exists(new_wal.path)
                if segment is not None:
                    segment.close()
                writer.abort()
                remove_if_exists(segment_path)
            else:
                # manifest 已经指向新 Segment，不能删文件；标记失败，交给重启恢复。
                if new_wal is not None:
                    new_wal.close()
                if segment is not None:
                    segment.close()
                self._failed = True
            raise

    def _maybe_compact(self) -> None:
        if self._active_snapshots:
            return
        if self.compact_segments and len(self._segments) >= self.compact_segments:
            self._compact_segments()

    def _compact_segments(self) -> int:
        """把全部 Segment 合并成一个，去掉旧版本和 tombstone。"""
        if self._active_snapshots:
            raise TransactionError("存在活动快照，暂时不能 compaction")
        if len(self._segments) <= 1:
            return 0
        if self._mem:
            raise EngineError("compact 前必须先把 MemTable 刷盘")
        segment_rel = self._new_segment_name(self._last_seq)
        segment_path = self._rel_path(segment_rel)
        temp_path = segment_path.with_name(segment_path.name + ".tmp")
        writer = SegmentWriter(temp_path, segment_path)
        new_segment: Optional[Segment] = None
        old_segments = dict(self._segments)
        manifest_written = False
        try:
            for key, location in list(self._latest.items()):
                if location.flags == FLAG_TOMBSTONE:
                    continue
                if location.segment is None:
                    raise EngineError("compact 时发现未刷盘的文档")
                document = self._read_doc_locked(key)
                if document is None:
                    raise CorruptionError(f"compact 时发现非 tombstone 文档缺失：{key!r}")
                writer.add(key[0], key[1], location.seq, FLAG_PUT, jsonb.dumps(document))
            entries = writer.finish()
            new_segment = Segment(segment_path)

            manifest = dict(self._manifest)
            manifest["segments"] = [segment_rel]
            manifest["next_lsn"] = max(self._next_lsn, self._last_seq + 1)
            self._write_manifest(manifest)
            manifest_written = True

            self._segments = {segment_rel: new_segment}
            new_segment = None
            self._latest = {
                key: _Location(entry.seq, segment_rel, entry.offset, entry.length, entry.flags)
                for key, entry in entries.items()
            }
            self._versions = {
                key: [(location.seq, location, location.flags == FLAG_TOMBSTONE)]
                for key, location in self._latest.items()
            }
            self._cache.clear()
            for old in old_segments.values():
                old.close()
            for relative in old_segments:
                remove_if_exists(self._rel_path(relative))
            return len(entries)
        except BaseException:
            if not manifest_written:
                if new_segment is not None:
                    new_segment.close()
                writer.abort()
                remove_if_exists(segment_path)
            else:
                self._failed = True
            raise

    def compact(self) -> int:
        with self._lock:
            self._check_open()
            if self._mem:
                self._flush_memtable()
            return self._compact_segments()

    def flush(self) -> int:
        with self._lock:
            self._check_open()
            return self._flush_memtable()

    def sync(self) -> None:
        with self._lock:
            self._check_open()
            if self._wal is not None:
                self._wal.sync()

    def close(self, flush: bool = True) -> None:
        with self._lock:
            if self._closed:
                return
            error: Optional[BaseException] = None
            try:
                if flush and self._mem and not self._failed:
                    self._flush_memtable()
            except BaseException as exc:
                error = exc
            finally:
                try:
                    if self._wal is not None:
                        self._wal.close()
                finally:
                    for segment in self._segments.values():
                        segment.close()
                    self._segments.clear()
                    self._cache.close()
                    self._process_lock.release()
                    self._closed = True
            if error is not None:
                raise error

    def __enter__(self) -> "JsonEngine":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # ------------------------------------------------------------ 元数据/统计

    def create_collection(self, collection: str) -> None:
        collection = self._validate_collection(collection)
        with self._lock:
            self._check_open()
            if collection in self._collections:
                return
            self._collections.add(collection)
            manifest = dict(self._manifest)
            manifest["collections"] = sorted(self._collections)
            self._write_manifest(manifest)

    def list_collections(self) -> list[str]:
        with self._lock:
            self._check_open()
            return sorted(self._collections | {key[0] for key in self._latest})

    def cache_stats(self) -> dict:
        with self._lock:
            return self._cache.stats()

    def clear_cache(self) -> None:
        with self._lock:
            self._cache.clear()

    def stats(self) -> dict:
        with self._lock:
            self._check_open()
            documents = sum(1 for location in self._latest.values() if location.flags != FLAG_TOMBSTONE)
            return {
                "root": str(self.root),
                "collections": self.list_collections(),
                "documents": documents,
                "segments": len(self._segments),
                "memtable_bytes": self._mem_bytes,
                "memtable_limit": self.memtable_bytes,
                "cache": self._cache.stats(),
                "last_lsn": self._last_seq,
                "next_lsn": self._next_lsn,
                "wal_file": self._manifest.get("wal_file", ""),
                "checkpoint_lsn": self._manifest.get("checkpoint_lsn", 0),
            }


class Snapshot:
    """只读 MVCC 快照；生命周期内始终看到 snapshot_seq 之前的数据。"""

    def __init__(self, engine: JsonEngine, snapshot_seq: int) -> None:
        self.engine = engine
        self.snapshot_seq = snapshot_seq
        self._closed = False

    def get(self, collection: str, doc_id: str) -> Optional[dict]:
        if self._closed:
            raise EngineClosedError("快照已关闭")
        collection = self.engine._validate_collection(collection)
        doc_id = self.engine._validate_doc_id(doc_id)
        with self.engine._lock:
            self.engine._check_open()
            document = self.engine._read_doc_at((collection, doc_id), self.snapshot_seq)
            return copy.deepcopy(document) if document is not None else None

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self.engine._close_snapshot()

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


class Transaction:
    def __init__(self, engine: JsonEngine) -> None:
        self.engine = engine
        self._ops: dict[tuple[str, str], _StagedOp] = {}
        self._closed = False
        self._acquired = False
        self._token = uuid.uuid4().hex
        self.snapshot_seq = 0
        self._snapshot_open = False

    def _acquire(self) -> None:
        if self._acquired:
            raise TransactionError("事务已经处于活动状态")
        with self.engine._lock:
            self.engine._check_open()
            self.snapshot_seq = self.engine._last_seq
            self.engine._active_snapshots += 1
            self._snapshot_open = True
        self._acquired = True

    def _release(self) -> None:
        try:
            self.engine._row_locks.release(self._token)
        finally:
            if self._snapshot_open:
                self._snapshot_open = False
                self.engine._close_snapshot()
            self._acquired = False

    def lock_row(self, collection: str, doc_id: str, timeout: float = 5.0) -> None:
        self._ensure_active()
        collection = self.engine._validate_collection(collection)
        doc_id = self.engine._validate_doc_id(doc_id)
        self.engine._row_locks.acquire(self._token, (collection, doc_id), timeout)

    def __enter__(self) -> "Transaction":
        self._acquire()
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if not self._closed:
            self._finish(commit=exc_type is None)
        return False

    def _ensure_active(self) -> None:
        if self._closed:
            raise TransactionError("事务已结束")
        if not self._acquired:
            raise TransactionError("事务尚未开始，请使用 with engine.transaction()")

    def put(self, collection: str, doc_id: str, document: dict) -> None:
        self._ensure_active()
        collection = self.engine._validate_collection(collection)
        doc_id = self.engine._validate_doc_id(doc_id)
        value, payload, size = self.engine._prepare_document(document)
        key = (collection, doc_id)
        self._ops[key] = _StagedOp(OP_PUT, collection, doc_id, payload, value, size)

    def delete(self, collection: str, doc_id: str) -> None:
        self._ensure_active()
        collection = self.engine._validate_collection(collection)
        doc_id = self.engine._validate_doc_id(doc_id)
        key = (collection, doc_id)
        self._ops[key] = _StagedOp(OP_DELETE, collection, doc_id, b"", None, 0)

    def get(self, collection: str, doc_id: str) -> Optional[dict]:
        self._ensure_active()
        collection = self.engine._validate_collection(collection)
        doc_id = self.engine._validate_doc_id(doc_id)
        key = (collection, doc_id)
        op = self._ops.get(key)
        if op is not None:
            if op.kind == OP_DELETE:
                return None
            return copy.deepcopy(op.document)
        with self.engine._lock:
            self.engine._check_open()
            document = self.engine._read_doc_at(key, self.snapshot_seq)
            return copy.deepcopy(document) if document is not None else None

    def exists(self, collection: str, doc_id: str) -> bool:
        return self.get(collection, doc_id) is not None

    def commit(self) -> None:
        self._finish(commit=True)

    def rollback(self) -> None:
        self._finish(commit=False)

    def _finish(self, commit: bool) -> None:
        if self._closed:
            return
        error: Optional[BaseException] = None
        try:
            if commit and self._ops:
                engine = self.engine
                with engine._lock:
                    engine._check_open()
                    for key in self._ops:
                        latest = engine._latest.get(key)
                        if latest is not None and latest.seq > self.snapshot_seq:
                            raise TransactionConflictError(f"写冲突：{key!r} 在事务开始后被修改")
                    txid = engine._next_lsn
                    engine._next_lsn = txid + 1
                    wal_ops = [
                        WALOp(op.kind, op.collection, op.doc_id, op.payload) for op in self._ops.values()
                    ]
                    try:
                        if engine._wal is None:
                            raise EngineError("WAL 未打开")
                        engine._wal.append_transaction(txid, wal_ops, sync=engine.sync_writes)
                    except BaseException:
                        # WAL 可能留下半条记录，后续写入不能继续追加。
                        engine._failed = True
                        raise
                    try:
                        engine._apply_commit(txid, self._ops.values())
                    except BaseException:
                        # WAL 已提交，重启后会重放；当前进程不再继续写。
                        engine._failed = True
                        raise
                    # flush 触发的 compaction 不能被当前事务快照阻塞。
                    self._release()
                    engine._maybe_flush()
        except BaseException as exc:
            error = exc
        finally:
            self._ops.clear()
            self._closed = True
            self._release()
        if error is not None:
            raise error
