"""jsonlite_engine v3 —— 记录文件 + schema.json 索引中心。

架构（按用户设计）：
1. 每条记录一个 JSON 文件：records/<_id>.json（保留可读性与细粒度写入）。
2. schema.json 是查询中枢：列定义、唯一列、记录总数 count、全部二级索引。
3. 分页走有序索引的窗口移动（bisect 定位 + 顺序扫描提前停止），
   不再全表排序；"按时间/热度取前 N"只花 O(offset+limit)。
4. 查询支持范围条件 {"col": {"$gt": v, "$lte": v, ...}}；
   未知列、未知操作符直接报错，绝不静默返回空。
5. 写操作实时维护内存索引；记录文件与 schema.json 攒批异步落盘，
   重启后凭 schema.json 免重建索引（count 不吻合则自动重建兜底）。
6. 长字符串外置：超过 blob_threshold 的字段值写入 blobs/<uuid>.blob，
   记录里只保留 {"$blob": "<name>"} 链接；加载时不读 blob 内容，
   因此大字段不占常驻内存。blob 文件只写不改，更新时生成新文件。

索引结构：
- hash  ：value -> {id,...}        等值查询与唯一约束，O(1)。
- order ：[(bucket, value, id)...] 升序列表，排序/范围/分页；
  bucket 为 _sort_value 类型分桶，保证混合类型可比。

兼容：旧快照表（data.json）与旧 schema 文件（无索引字段）均可读取。
"""

import atexit
import bisect
import copy
import itertools
import json
import os
import re
import shutil
import threading
import uuid
from pathlib import Path
from typing import Any, Dict, Iterable, Optional, Set, Tuple

try:  # orjson 是可选加速依赖，缺失时自动退回标准库
    import orjson as _orjson
except ImportError:  # pragma: no cover
    _orjson = None


def _dumps(obj: Any, indent: bool = True) -> bytes:
    if _orjson is not None:
        try:
            return _orjson.dumps(obj, option=_orjson.OPT_INDENT_2 if indent else None)
        except TypeError:
            pass
    return json.dumps(obj, ensure_ascii=False, indent=2 if indent else None).encode("utf-8")


def _loads(raw) -> Any:
    if _orjson is not None:
        try:
            return _orjson.loads(raw)
        except ValueError:
            pass
    if isinstance(raw, (bytes, bytearray, memoryview)):
        raw = bytes(raw).decode("utf-8")
    return json.loads(raw)


def _is_nested(record: Dict[str, Any]) -> bool:
    return any(isinstance(v, (list, dict, set, tuple)) for v in record.values())


_SENTINEL = "\U0010ffff"  # 大于任何合法字符串，有序索引右边界用
_OPS = {"$gt", "$gte", "$lt", "$lte", "$eq", "$ne", "$in"}
_RANGE_OPS = {"$gt", "$gte", "$lt", "$lte", "$eq"}
_BLOB_KEY = "$blob"  # 记录里的 blob 链接：{"$blob": "<文件名>"}
_BLOB_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_TMP_SEQ = itertools.count(1)
_TMP_SEQ_LOCK = threading.Lock()


def _next_tmp_id() -> int:
    with _TMP_SEQ_LOCK:
        return next(_TMP_SEQ)


def _sort_value(value: Any) -> tuple:
    """类型分桶排序键：None < bool < 数字 < 字符串 < 其他(JSON 文本)。"""
    if value is None:
        return (0, "")
    if isinstance(value, bool):
        return (1, int(value))
    if isinstance(value, (int, float)):
        return (2, value)
    if isinstance(value, str):
        return (3, value)
    return (4, json.dumps(value, ensure_ascii=False, sort_keys=True))


def _native_key(value: Any):
    try:
        hash(value)
    except TypeError:
        return None
    return value


def _hash_key(value: Any):
    key = _native_key(value)
    if key is None:
        return (
            "fp",
            json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        )
    return key


def _is_blob_ref(value: Any) -> bool:
    """判断一个值是否是 blob 链接（严格单键 {"$blob": "..."}）。"""
    return isinstance(value, dict) and len(value) == 1 and isinstance(value.get(_BLOB_KEY), str)


class _TableStore:
    """单表内存态。

    不变式：
    1. copy-on-write：记录放进 records 后不原地改，改动整体替换；
       浅拷贝即一致快照，处理可搬到表锁之外。
    2. 加锁顺序恒为 io_lock -> 表锁（单向），业务路径不取 io_lock。
    3. nested 集合只增不删（单调超集），锁外读取安全。
    4. schema.json 里的 count/索引是派生物：加载时仅当 count 与记录数吻合
       且结构完整才采信，否则从记录重建。记录文件是唯一真相。
    """

    __slots__ = (
        "schema",
        "records",
        "hash_indexes",
        "order_indexes",
        "auto_indexed",
        "nested",
        "blob_columns",
        "inflight_blobs",
        "mode",
        "io_lock",
        "generation",
        "flushed_gen",
        "pending_write",
        "pending_delete",
        "schema_pending",
        "meta_writes",
    )

    def __init__(self, schema: Dict[str, Any], mode: str) -> None:
        self.schema = schema
        self.mode = mode
        self.records: Dict[str, Dict[str, Any]] = {}
        self.hash_indexes: Dict[str, Dict[Any, Set[str]]] = {}
        self.order_indexes: Dict[str, list] = {}
        self.auto_indexed: Set[str] = set()
        self.nested: Set[str] = set()
        # column -> 含 blob 链接的记录数；用于拒绝在 blob 列上建索引/查询
        self.blob_columns: Dict[str, int] = {}
        # 已被刷盘快照引用、但还没写完的 blob；GC 不能删这些文件
        self.inflight_blobs: Set[str] = set()
        self.io_lock = threading.RLock()
        self.generation = 0
        self.flushed_gen = -1
        self.pending_write: Set[str] = set()
        self.pending_delete: Set[str] = set()
        self.schema_pending = False
        self.meta_writes = 0


class JsonDatabase:
    """文件夹型数据库：每个表 = 目录（schema.json + records/<_id>.json）。"""

    def __init__(
        self,
        root: str | Path,
        async_flush: bool = True,
        flush_interval: float = 0.05,
        dirty_threshold: int = 200,
        meta_threshold: int = 500,
        auto_index: bool = True,
        layout: str = "files",
        blob_threshold: Optional[int] = 150,
        blob_dir: str = "blobs",
        auto_migrate_blobs: bool = True,
    ) -> None:
        if layout not in ("files", "snapshot"):
            raise ValueError('layout 只能是 "files" 或 "snapshot"')
        if blob_threshold is not None and int(blob_threshold) <= 0:
            blob_threshold = None
        blob_dir = str(blob_dir).strip()
        if not blob_dir or "/" in blob_dir or "\\" in blob_dir or blob_dir in (".", ".."):
            raise ValueError("blob_dir 必须是不含路径分隔符的目录名")
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.async_flush = async_flush
        self.flush_interval = flush_interval
        self.dirty_threshold = dirty_threshold
        self.meta_threshold = max(meta_threshold, dirty_threshold)
        self.auto_index = auto_index
        self.layout = layout
        self.blob_threshold = None if blob_threshold is None else int(blob_threshold)
        self.blob_dir = blob_dir
        self.auto_migrate_blobs = auto_migrate_blobs

        self._global_lock = threading.RLock()
        self._stores: Dict[str, _TableStore] = {}
        self._locks: Dict[str, threading.RLock] = {}
        self._known: Optional[Set[str]] = None
        self._absent: Set[str] = set()
        self._cache_hits = 0
        self._cache_misses = 0
        self._writes = 0
        self._disk_writes = 0
        self._flusher: Optional[threading.Thread] = None
        self._stopping = threading.Event()
        self._wake = threading.Event()

        if async_flush:
            atexit.register(self.close)

    # --------------------------------------------------------- 锁与路径

    def _lock(self, table: str) -> threading.RLock:
        table = self._validate_name(table)
        with self._global_lock:
            lock = self._locks.get(table)
            if lock is None:
                lock = threading.RLock()
                self._locks[table] = lock
            return lock

    @staticmethod
    def _validate_name(name: str) -> str:
        name = str(name).strip()
        if not name:
            raise ValueError("表名不能为空")
        if not name.replace("_", "").replace("-", "").isalnum():
            raise ValueError("表名只能包含字母、数字、下划线或连字符")
        return name

    def _table_path(self, table: str) -> Path:
        return self.root / self._validate_name(table)

    def _schema_path(self, table: str) -> Path:
        return self._table_path(table) / "schema.json"

    def _records_path(self, table: str) -> Path:
        return self._table_path(table) / "records"

    def _record_path(self, table: str, record_id: str) -> Path:
        safe_id = str(record_id).replace("/", "_").replace("\\", "_").replace("\x00", "_")
        if not safe_id:
            raise ValueError("记录 ID 不能为空")
        return self._records_path(table) / f"{safe_id}.json"

    # ------------------------------------------------------------- blob

    def _blobs_path(self, table: str) -> Path:
        return self._table_path(table) / self.blob_dir

    def _blob_path(self, table: str, blob_name: str) -> Path:
        name = str(blob_name)
        if not _BLOB_NAME.fullmatch(name) or name in (".", ".."):
            raise ValueError(f"非法 blob 文件名：{blob_name!r}")
        return self._blobs_path(table) / name

    def _write_blob(self, table: str, value: str) -> str:
        """写入一个全新的 blob 文件并返回文件名。绝不覆盖已有 blob。"""
        name = f"{uuid.uuid4().hex}.blob"
        self._atomic_write_bytes(self._blob_path(table, name), value.encode("utf-8"))
        return name

    def _read_blob_file(self, table: str, blob_name: str) -> str:
        path = self._blob_path(table, blob_name)
        try:
            return path.read_bytes().decode("utf-8")
        except FileNotFoundError as error:
            raise FileNotFoundError(f"blob 文件缺失：{path}") from error

    @staticmethod
    def _protected_columns(store: _TableStore, extra: Iterable[str] = ()) -> Set[str]:
        """唯一列与已建索引列必须留在记录里，不能外置，否则查询/唯一性会坏。"""
        protected = set(store.schema.get("unique_columns", []))
        protected.update(store.hash_indexes)
        protected.update(store.order_indexes)
        protected.update(extra)
        return protected

    def _externalize_record(self, table: str, record: Dict[str, Any], protected: Set[str]) -> Set[str]:
        """把记录里超长字符串换成 blob 链接，返回本次外置的列名。"""
        if self.blob_threshold is None:
            return set()
        externalized: Set[str] = set()
        for column, value in list(record.items()):
            if column == "_id" or column in protected:
                continue
            if isinstance(value, str) and len(value) > self.blob_threshold:
                record[column] = {_BLOB_KEY: self._write_blob(table, value)}
                externalized.add(column)
        return externalized

    @staticmethod
    def _bump_blob_column(store: _TableStore, column: str, delta: int) -> None:
        count = store.blob_columns.get(column, 0) + delta
        if count > 0:
            store.blob_columns[column] = count
        else:
            store.blob_columns.pop(column, None)

    @staticmethod
    def _recount_blob_columns(store: _TableStore) -> None:
        counts: Dict[str, int] = {}
        for record in store.records.values():
            for column, value in record.items():
                if _is_blob_ref(value):
                    counts[column] = counts.get(column, 0) + 1
        store.blob_columns = counts

    @staticmethod
    def _blob_refs_in(records: Iterable[Dict[str, Any]]) -> Set[str]:
        refs: Set[str] = set()
        for record in records:
            for value in record.values():
                if _is_blob_ref(value):
                    refs.add(value[_BLOB_KEY])
        return refs

    # --------------------------------------------------------- 表清单

    def _scan_known(self) -> Set[str]:
        known = set()
        if self.root.is_dir():
            for path in self.root.iterdir():
                if path.is_dir() and ((path / "schema.json").exists() or (path / "data.json").exists()):
                    known.add(path.name)
        self._known = known
        return known

    def _is_known(self, table: str) -> bool:
        if table in self._stores:
            return True
        if self._known is None:
            self._scan_known()
        if table in self._known or table in self._absent:
            return table in self._known
        self._scan_known()
        if table not in self._known:
            self._absent.add(table)
            return False
        return True

    # ------------------------------------------------------------- 索引

    def build_hash_index(self, store: _TableStore, column: str) -> None:
        idx: Dict[Any, Set[str]] = {}
        for rid, record in store.records.items():
            if column in record:
                idx.setdefault(_hash_key(record[column]), set()).add(rid)
        store.hash_indexes[column] = idx

    def build_order_index(self, store: _TableStore, column: str) -> None:
        entries = [
            (*_sort_value(record[column]), rid) for rid, record in store.records.items() if column in record
        ]
        entries.sort()
        store.order_indexes[column] = entries

    def create_index(self, table: str, column: str, order: bool = True) -> Dict[str, str]:
        """显式建索引（热帖榜/时间线）。同时建 hash 与 order 两份。"""
        table = self._validate_name(table)
        with self._lock(table):
            store = self._load_store(table)
            if column not in store.schema["columns"]:
                raise ValueError(f"列不存在：{column}")
            if column in store.blob_columns:
                raise ValueError(f"字段已外置为 blob，不能建索引：{column}")
            if column not in store.hash_indexes:
                self.build_hash_index(store, column)
            if order and column not in store.order_indexes:
                self.build_order_index(store, column)
            store.auto_indexed.add(column)
            store.schema_pending = True
        self._post_write(table, store)
        kinds = [
            k
            for k, has in (
                ("hash", column in store.hash_indexes),
                ("order", order and column in store.order_indexes),
            )
            if has
        ]
        return {"table": table, "column": column, "type": "+".join(kinds)}

    def list_indexes(self, table: str) -> Dict[str, Any]:
        with self._lock(table):
            store = self._load_store(table)
            return {
                "hash": {c: len(idx) for c, idx in store.hash_indexes.items()},
                "order": {c: len(lst) for c, lst in store.order_indexes.items()},
            }

    def _maybe_auto_index(self, store: _TableStore, column: str, order: bool) -> None:
        if not self.auto_index or len(store.records) < 32:
            return
        if column in store.blob_columns:  # blob 列不建索引（也不该走到这里）
            return
        if order:
            if column not in store.order_indexes:
                self.build_order_index(store, column)
                store.schema_pending = True
        elif column not in store.hash_indexes:
            self.build_hash_index(store, column)
            store.schema_pending = True

    def _check_unique(self, store: _TableStore, record: Dict[str, Any], exclude: Optional[str]) -> None:
        for column in store.schema.get("unique_columns", []):
            if column not in record:
                continue
            key = _hash_key(record[column])
            for owner in store.hash_indexes.get(column, {}).get(key, ()):
                if owner != exclude:
                    raise ValueError(f"字段 {column} 的值重复：{record[column]}")

    def _index_record(self, store: _TableStore, record: Dict[str, Any], rid: str) -> None:
        for column in list(store.hash_indexes):
            if column in record:
                store.hash_indexes[column].setdefault(_hash_key(record[column]), set()).add(rid)
        for column in list(store.order_indexes):
            if column in record:
                bisect.insort(store.order_indexes[column], (*_sort_value(record[column]), rid))

    def _unindex_record(self, store: _TableStore, record: Dict[str, Any], rid: str) -> None:
        for column in list(store.hash_indexes):
            if column in record:
                bucket = store.hash_indexes[column].get(_hash_key(record[column]))
                if bucket:
                    bucket.discard(rid)
        for column in list(store.order_indexes):
            if column not in record:
                continue
            lst = store.order_indexes[column]
            entry = (*_sort_value(record[column]), rid)
            pos = bisect.bisect_left(lst, entry)
            if pos < len(lst) and lst[pos] == entry:
                lst.pop(pos)
                continue
            for probe in list(range(pos - 1, -1, -1)) + list(range(pos, len(lst))):
                if lst[probe][2] == rid:
                    lst.pop(probe)
                    break

    # --------------------------------------------------------- schema 编解码

    def _serialize_schema(self, store: _TableStore) -> Dict[str, Any]:
        indexes: Dict[str, Any] = {}
        for column, idx in store.hash_indexes.items():
            entries, native_only = [], True
            for key, ids in idx.items():
                if isinstance(key, tuple):  # 含不可 JSON 化/嵌套值：不落盘，重启重建
                    native_only = False
                    break
                entries.append([key, sorted(ids)])
            if native_only:
                indexes[column] = {"type": "hash", "entries": entries}
        for column, lst in store.order_indexes.items():
            indexes[column] = {"type": "order", "entries": [list(e) for e in lst]}
        return {
            "table": store.schema["table"],
            "columns": store.schema["columns"],
            "unique_columns": store.schema.get("unique_columns", []),
            "count": len(store.records),
            "blob_columns": sorted(store.blob_columns),
            "indexes": indexes,
        }

    def _restore_indexes(self, store: _TableStore, raw: Dict[str, Any]) -> bool:
        """从 schema.json 恢复索引。count 不吻合、索引缺失或结构异常则整体重建。"""
        if raw.get("count") is None or raw.get("count") != len(store.records):
            return False
        indexes = raw.get("indexes")
        if not isinstance(indexes, dict):
            return False
        wanted = set(store.schema.get("unique_columns", []))
        for column in wanted:
            spec = indexes.get(column)
            if column not in indexes or not isinstance(spec, dict) or spec.get("type") != "hash":
                return False
        try:
            for column, spec in indexes.items():
                if column in store.blob_columns and column not in wanted:
                    continue  # blob 列不持久化/恢复索引
                if spec.get("type") == "hash":
                    rebuilt: Dict[Any, Set[str]] = {}
                    for key, ids in spec["entries"]:
                        rebuilt[_json_key(key)] = set(ids)
                    store.hash_indexes[column] = rebuilt
                    store.auto_indexed.add(column)
                elif spec.get("type") == "order":
                    store.order_indexes[column] = [tuple(e) for e in spec["entries"]]
                    store.auto_indexed.add(column)
                else:
                    return False
            # 交叉校验：每个唯一列的条目总数应等于含该列的记录数
            for column in wanted:
                expect = sum(1 for r in store.records.values() if column in r)
                got = sum(len(ids) for ids in store.hash_indexes[column].values())
                if got != expect:
                    return False
            return True
        except Exception:  # noqa: BLE001 - 索引坏了就重建，不影响数据
            store.hash_indexes.clear()
            store.order_indexes.clear()  # 重新按唯一列种子
            for column in store.schema.get("unique_columns", []):
                store.hash_indexes.setdefault(column, {})
            return False

    # ------------------------------------------------------------- 加载

    def _load_store(self, table: str) -> _TableStore:
        with self._lock(table):
            store = self._stores.get(table)
            if store is not None:
                self._cache_hits += 1
                return store

            self._cache_misses += 1
            schema_path = self._schema_path(table)
            snapshot = self._table_path(table) / "data.json"
            if schema_path.exists():
                store = self._load_files(table)
            elif snapshot.exists():
                store = self._load_snapshot(table, snapshot)  # 兼容旧快照表
            else:
                raise LookupError(f"表不存在：{table}")

            self._stores[table] = store
            if self._known is not None:
                self._known.add(table)
            self._absent.discard(table)
            if store.pending_write and self.async_flush:
                # 加载时迁移出的 blob 链接交给后台刷盘；这里不直接落盘，
                # 以免在持有表锁时再去拿 io_lock（锁序恒为 io_lock -> 表锁）。
                self._wake.set()
                self._ensure_flusher()
            return store

    def _load_snapshot(self, table: str, snapshot: Path) -> _TableStore:
        data = self._read_json(snapshot)
        store = _TableStore(
            {
                "table": table,
                "columns": data.get("columns", []),
                "unique_columns": data.get("unique_columns", []),
            },
            mode="snapshot",
        )
        for rid, record in data.get("records", {}).items():
            record["_id"] = rid
            store.records[rid] = record
            if _is_nested(record):
                store.nested.add(rid)
        self._recount_blob_columns(store)
        for column in store.schema["unique_columns"]:
            self.build_hash_index(store, column)
        store.generation = store.flushed_gen = 0
        return store

    def _load_files(self, table: str) -> _TableStore:
        raw = self._read_json(self._schema_path(table))
        store = _TableStore(
            {
                "table": raw.get("table", table),
                "columns": raw.get("columns", []),
                "unique_columns": raw.get("unique_columns", []),
            },
            mode="files",
        )
        raw_indexes = raw.get("indexes")
        protected = set(store.schema.get("unique_columns", []))
        if isinstance(raw_indexes, dict):
            protected.update(raw_indexes)
        migrated = 0
        records_path = self._records_path(table)
        if records_path.is_dir():
            for path in records_path.glob("*.json"):
                record = self._read_json(path)
                rid = str(record.get("_id") or path.stem)
                record["_id"] = rid
                # 首次加载旧数据时顺带把超长字段外置；之后记录里只有链接。
                if self.auto_migrate_blobs:
                    if self._externalize_record(table, record, protected):
                        store.pending_write.add(rid)
                        migrated += 1
                store.records[rid] = record
                if _is_nested(record):
                    store.nested.add(rid)
        self._recount_blob_columns(store)
        if not self._restore_indexes(store, raw):
            store.hash_indexes.clear()
            store.order_indexes.clear()
            for column in store.schema.get("unique_columns", []):
                self.build_hash_index(store, column)
        if migrated:
            if self.async_flush:
                store.generation = 1
                store.flushed_gen = 0
                store.meta_writes = migrated
            else:
                # 同步模式：表还没发布到 _stores，这里直接写迁移后的记录，
                # 避免在持表锁时再去拿 io_lock（会违反锁序）。
                for rid in list(store.pending_write):
                    self._atomic_write_bytes(
                        self._record_path(table, rid),
                        _dumps(store.records[rid], indent=True),
                    )
                    store.pending_write.discard(rid)
                    self._disk_writes += 1
                store.generation = store.flushed_gen = 0
                store.meta_writes = 0
        else:
            store.generation = store.flushed_gen = 0
        return store

    def _store_or_none(self, table: str) -> Optional[_TableStore]:
        store = self._stores.get(table)
        if store is not None:
            self._cache_hits += 1
            return store
        if not self._is_known(table):
            return None
        return self._load_store(table)

    # ------------------------------------------------------------- 落盘

    def _touch(self, store: _TableStore) -> None:
        """标脏。调用方持表锁；本方法绝不做磁盘 IO。"""
        self._writes += 1
        store.generation += 1
        store.meta_writes += 1
        if store.mode == "snapshot":
            store.pending_write.clear()  # 快照模式记录集合本身即待写状态

    def _queue_write(self, store: _TableStore, rid: str) -> None:
        if store.mode == "files":
            store.pending_delete.discard(rid)
            store.pending_write.add(rid)

    def _queue_delete(self, store: _TableStore, rid: str) -> None:
        if store.mode == "files":
            store.pending_write.discard(rid)
            store.pending_delete.add(rid)

    def _post_write(self, table: str, store: _TableStore) -> None:
        """必须在释放表锁之后调用。异步模式绝不在业务线程落盘。"""
        if not self.async_flush:
            self._flush_table(table, store)
            return
        with self._lock(table):
            urgent = (
                len(store.pending_write) + len(store.pending_delete) >= self.dirty_threshold
                or store.meta_writes >= self.meta_threshold
                or store.schema_pending
            )
        if urgent:
            self._wake.set()
        self._ensure_flusher()

    def _ensure_flusher(self) -> None:
        if self._flusher is not None and self._flusher.is_alive():
            return
        with self._global_lock:
            if self._flusher is not None and self._flusher.is_alive():
                return
            self._stopping.clear()
            self._flusher = threading.Thread(
                target=self._flush_loop, name="jsonlite_engine-flush", daemon=True
            )
            self._flusher.start()

    def _flush_loop(self) -> None:
        while not self._stopping.is_set():
            self._wake.wait(self.flush_interval)
            self._wake.clear()
            if self._stopping.is_set():
                break
            try:
                self.flush_all()
            except Exception:  # noqa: BLE001 - 后台线程不能因单次失败终止
                pass

    def _flush_table(self, table: str, store: _TableStore, full: bool = False) -> int:
        if store.mode == "snapshot":
            return self._flush_snapshot(table, store)
        return self._flush_files(table, store, full)

    def _flush_files(self, table: str, store: _TableStore, full: bool = False) -> int:
        # 表锁内：摘待写清单 + 序列化 schema（记录 dict 是浅拷贝引用）
        with self._lock(table):
            gen = store.generation
            need_schema = store.schema_pending or full or store.meta_writes >= self.meta_threshold
            if (
                not store.pending_write
                and not store.pending_delete
                and not need_schema
                and store.flushed_gen == gen
            ):
                return 0
            writes = {rid: store.records[rid] for rid in store.pending_write if rid in store.records}
            deletes = list(store.pending_delete)
            store.pending_write.clear()
            store.pending_delete.clear()
            # schema.json（count + 全部索引）只在达到阈值时合并重写；
            # 中间状态由记录文件兜底——重启后 count 不吻合会自动重建索引。
            # 若每次都重写，等于把快照布局的写放大又搬回来了。
            schema_payload = self._serialize_schema(store) if need_schema else None
            store.schema_pending = False
            if need_schema:
                store.meta_writes = 0
            # 这次快照可能引用旧 blob：记下来，防止刷盘途中被 gc_blobs 删掉
            inflight = self._blob_refs_in(writes.values())
            store.inflight_blobs.update(inflight)

        # 表锁外：序列化 + 写文件
        count = 0
        with store.io_lock:
            try:
                for rid in deletes:
                    path = self._record_path(table, rid)
                    if path.exists():
                        path.unlink()
                        count += 1
                for rid, record in writes.items():
                    self._atomic_write_bytes(self._record_path(table, rid), _dumps(record, indent=True))
                    count += 1
                if schema_payload is not None:
                    self._atomic_write_bytes(self._schema_path(table), _dumps(schema_payload, indent=True))
                    count += 1
                store.flushed_gen = gen
            finally:
                if inflight:
                    with self._lock(table):
                        store.inflight_blobs.difference_update(inflight)
        self._disk_writes += count
        return count

    def _flush_snapshot(self, table: str, store: _TableStore) -> int:
        with store.io_lock:
            with self._lock(table):
                gen = store.generation
                if gen == store.flushed_gen and not store.schema_pending:
                    return 0
                records = dict(store.records)
                schema = copy.deepcopy(store.schema)
                store.schema_pending = False
                inflight = self._blob_refs_in(records.values())
                store.inflight_blobs.update(inflight)
            try:
                payload = {
                    "columns": schema["columns"],
                    "unique_columns": schema.get("unique_columns", []),
                    "records": records,
                }
                self._atomic_write_bytes(self._table_path(table) / "data.json", _dumps(payload, indent=True))
                store.flushed_gen = gen
            finally:
                if inflight:
                    with self._lock(table):
                        store.inflight_blobs.difference_update(inflight)
        self._disk_writes += 1
        return 1

    def flush(self, table: Optional[str] = None) -> int:
        """强制落盘（含 schema.json），返回本次文件操作数。"""
        total = 0
        names = [self._validate_name(table)] if table else list(self._stores)
        for name in names:
            store = self._stores.get(name)
            if store is not None:
                total += self._flush_table(name, store, full=True)
        return total

    def flush_all(self) -> int:
        return self.flush()

    def stop_flusher(self) -> None:
        self._stopping.set()
        self._wake.set()
        flusher = self._flusher
        if flusher is not None and flusher.is_alive():
            flusher.join(timeout=2)
        self._flusher = None

    def close(self) -> None:
        self.flush_all()
        self.stop_flusher()

    # ------------------------------------------------------------------ 表

    def create_table(
        self, table: str, columns: Iterable[str], unique_columns: Iterable[str] = ()
    ) -> Dict[str, Any]:
        table = self._validate_name(table)

        with self._lock(table):
            if self._is_known(table):
                schema = self.read_table(table)
                if unique_columns:
                    return self.set_unique_columns(table, unique_columns)
                return schema

            column_names = list(dict.fromkeys(str(c).strip() for c in columns if str(c).strip()))
            if not column_names:
                raise ValueError("至少需要一个列")
            unique_names = list(dict.fromkeys(str(c).strip() for c in unique_columns if str(c).strip()))
            unknown = set(unique_names) - set(column_names)
            if unknown:
                raise ValueError(f"唯一字段不属于表列：{sorted(unknown)}")

            mode = self.layout
            schema = {
                "table": table,
                "columns": column_names,
                "unique_columns": unique_names,
            }
            store = _TableStore(copy.deepcopy(schema), mode=mode)
            for column in unique_names:
                store.hash_indexes[column] = {}
            # 建表时写骨架文件（此时表未注册，无并发刷盘，不需要 io_lock）
            self._table_path(table).mkdir(parents=True, exist_ok=True)
            if mode == "files":
                self._records_path(table).mkdir(parents=True, exist_ok=True)
                self._atomic_write_bytes(
                    self._schema_path(table),
                    _dumps(self._serialize_schema(store), indent=True),
                )
            else:
                self._atomic_write_bytes(
                    self._table_path(table) / "data.json",
                    _dumps({**schema, "records": {}}, indent=True),
                )
            store.generation = store.flushed_gen = 0

            self._stores[table] = store
            if self._known is not None:
                self._known.add(table)
            self._absent.discard(table)
            return copy.deepcopy(schema)

    def read_table(self, table: str) -> Dict[str, Any]:
        table = self._validate_name(table)
        with self._lock(table):
            store = self._load_store(table)
            out = copy.deepcopy(store.schema)
            out["count"] = len(store.records)
            out["indexed_columns"] = {
                "hash": sorted(store.hash_indexes),
                "order": sorted(store.order_indexes),
            }
            out["blob_columns"] = sorted(store.blob_columns)
            return out

    def list_tables(self) -> list[str]:
        return sorted(self._scan_known())

    def has_table(self, table: str) -> bool:
        return self._is_known(self._validate_name(table))

    def add_column(self, table: str, column: str) -> Dict[str, Any]:
        table = self._validate_name(table)
        column = str(column).strip()
        if not column:
            raise ValueError("列名不能为空")
        with self._lock(table):
            store = self._load_store(table)
            if column not in store.schema["columns"]:
                store.schema["columns"].append(column)
                store.schema_pending = True
                store.generation += 1
        self._post_write(table, store)
        return copy.deepcopy(store.schema)

    def set_unique_columns(self, table: str, unique_columns: Iterable[str]) -> Dict[str, Any]:
        table = self._validate_name(table)
        with self._lock(table):
            store = self._load_store(table)
            allowed = set(store.schema["columns"])
            unique_names = list(dict.fromkeys(str(c).strip() for c in unique_columns if str(c).strip()))
            unknown = set(unique_names) - allowed
            if unknown:
                raise ValueError(f"唯一字段不属于表列：{sorted(unknown)}")
            blobbed = [column for column in unique_names if column in store.blob_columns]
            if blobbed:
                raise ValueError(f"字段已外置为 blob，不能设为唯一列：{blobbed}")
            for column in unique_names:
                self.build_hash_index(store, column)
                seen: Dict[Any, str] = {}
                for rid, record in store.records.items():
                    if column not in record:
                        continue
                    key = _hash_key(record[column])
                    if key in seen:
                        raise ValueError(f"字段 {column} 存在重复值：{record[column]}")
                    seen[key] = rid
            keep = set(unique_names) | store.auto_indexed
            for column in list(store.hash_indexes):
                if column not in keep and column not in store.order_indexes:
                    del store.hash_indexes[column]
            store.schema["unique_columns"] = unique_names
            store.schema_pending = True
            store.generation += 1
        self._post_write(table, store)
        return copy.deepcopy(store.schema)

    def count(self, table: str, query: Optional[Dict[str, Any]] = None) -> int:
        """无查询条件时 O(1)：读表内存计数（并持久化进 schema.json）。"""
        table = self._validate_name(table)
        with self._lock(table):
            store = self._store_or_none(table)
            if store is None:
                return 0
            if query is None:
                return len(store.records)
            self._validate_query(store, query, None)
            matched, _ = self._select(store, query, None, False, None, 0)
            return len(matched)

    def table_size(self, table: str) -> int:
        return self.count(table)

    # --------------------------------------------------------------- 记录

    def _export(
        self,
        table: str,
        record: Dict[str, Any],
        nested: bool,
        resolve_blobs: bool = False,
    ) -> Dict[str, Any]:
        out = copy.deepcopy(record) if nested else dict(record)
        if resolve_blobs:
            for column, value in out.items():
                if _is_blob_ref(value):
                    out[column] = self._read_blob_file(table, value[_BLOB_KEY])
        return out

    def insert(self, table: str, document: Dict[str, Any]) -> Dict[str, Any]:
        table = self._validate_name(table)
        with self._lock(table):
            store = self._load_store(table)
            allowed = set(store.schema["columns"])
            unknown = set(document) - allowed - {"_id"}
            if unknown:
                raise ValueError(f"未知列：{sorted(unknown)}")

            record = copy.deepcopy(document)
            rid = str(record.get("_id") or uuid.uuid4())
            record["_id"] = rid
            if rid in store.records:
                raise ValueError(f"记录已存在：{rid}")
            if store.mode == "files" and self._record_path(table, rid).exists():
                raise ValueError(f"记录已存在：{rid}")
            self._check_unique(store, record, None)
            self._externalize_record(table, record, self._protected_columns(store))

            store.records[rid] = record
            for column, value in record.items():
                if _is_blob_ref(value):
                    self._bump_blob_column(store, column, 1)
            if _is_nested(record):
                store.nested.add(rid)
            self._index_record(store, record, rid)
            self._touch(store)
            self._queue_write(store, rid)
            result = self._export(table, record, rid in store.nested)
        self._post_write(table, store)
        return result

    def get(self, table: str, record_id: str, resolve_blobs: bool = False) -> Optional[Dict[str, Any]]:
        table = self._validate_name(table)
        rid = str(record_id)
        with self._lock(table):
            store = self._store_or_none(table)
            if store is None:
                return None
            record = store.records.get(rid)
            if record is None:
                return None
            nested = rid in store.nested
            if resolve_blobs:
                # 读 blob 时保持表锁，避免读到一半被 update/gc 删掉文件
                return self._export(table, record, nested, True)
        return self._export(table, record, nested, False)

    def update(self, table: str, record_id: str, changes: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        table = self._validate_name(table)
        with self._lock(table):
            store = self._store_or_none(table)
            if store is None:
                return None
            rid = str(record_id)
            record = store.records.get(rid)
            if record is None:
                return None
            allowed = set(store.schema["columns"])
            unknown = set(changes) - allowed - {"_id"}
            if unknown:
                raise ValueError(f"未知列：{sorted(unknown)}")
            for column in store.schema.get("unique_columns", []):
                if column in changes and changes[column] != record.get(column):
                    raise ValueError(f"唯一字段不可修改：{column}")

            updated = dict(record)
            updated.update(changes)
            updated["_id"] = rid
            self._check_unique(store, updated, rid)
            externalized = self._externalize_record(table, updated, self._protected_columns(store))
            for column in set(changes) | externalized:
                if column == "_id":
                    continue
                was_blob = _is_blob_ref(record.get(column))
                now_blob = _is_blob_ref(updated.get(column))
                if was_blob != now_blob:
                    self._bump_blob_column(store, column, 1 if now_blob else -1)
            if _is_nested(updated):
                updated = copy.deepcopy(updated)
                store.nested.add(rid)
            else:
                updated = {k: copy.deepcopy(v) for k, v in updated.items()}

            self._unindex_record(store, record, rid)
            store.records[rid] = updated
            self._index_record(store, updated, rid)
            self._touch(store)
            self._queue_write(store, rid)
            result = self._export(table, updated, rid in store.nested)
        self._post_write(table, store)
        return result

    def delete(self, table: str, record_id: str) -> bool:
        table = self._validate_name(table)
        with self._lock(table):
            store = self._store_or_none(table)
            if store is None:
                return False
            rid = str(record_id)
            record = store.records.pop(rid, None)
            if record is None:
                return False
            for column, value in record.items():
                if _is_blob_ref(value):
                    self._bump_blob_column(store, column, -1)
            self._unindex_record(store, record, rid)
            self._touch(store)
            self._queue_delete(store, rid)
        self._post_write(table, store)
        return True

    def delete_many(self, table: str, query: Dict[str, Any]) -> int:
        table = self._validate_name(table)
        with self._lock(table):
            store = self._store_or_none(table)
            if store is None:
                return 0
            self._validate_query(store, query, None)
            matched, _ = self._select(store, query, None, False, None, 0)
            targets = [record["_id"] for record in matched]
            for rid in targets:
                record = store.records.pop(rid)
                for column, value in record.items():
                    if _is_blob_ref(value):
                        self._bump_blob_column(store, column, -1)
                self._unindex_record(store, record, rid)
                self._queue_delete(store, rid)
            if targets:
                self._touch(store)
        if targets:
            self._post_write(table, store)
        return len(targets)

    def read_blob(self, table: str, record_id: str, column: str) -> Any:
        """按需读取一个 blob 字段的完整内容；短字段直接返回原值。

        这样默认的 get/find 不需要把大字段读进内存，调用方真要内容时再读。
        """
        table = self._validate_name(table)
        with self._lock(table):
            store = self._store_or_none(table)
            if store is None:
                return None
            record = store.records.get(str(record_id))
            if record is None:
                return None
            value = record.get(column)
            if _is_blob_ref(value):
                # 在锁内读文件，防止并发 update/gc 让链接指向已删除的 blob
                return self._read_blob_file(table, value[_BLOB_KEY])
        return value

    def migrate_blobs(self, table: Optional[str] = None) -> int:
        """手动把已有记录里超过阈值的字符串迁移为 blob 链接，返回迁移字段数。

        默认打开表时也会自动迁移（auto_migrate_blobs=True）；本方法用于
        关闭了自动迁移、或想对已加载表重新执行一次的场景。
        """
        if self.blob_threshold is None:
            return 0
        tables = [self._validate_name(table)] if table else self.list_tables()
        total = 0
        for name in tables:
            changed = False
            with self._lock(name):
                store = self._load_store(name)
                protected = self._protected_columns(store)
                for rid, record in list(store.records.items()):
                    if not any(
                        isinstance(value, str) and len(value) > self.blob_threshold
                        for value in record.values()
                    ):
                        continue
                    updated = dict(record)
                    offloaded = self._externalize_record(name, updated, protected)
                    if not offloaded:
                        continue
                    store.records[rid] = updated
                    if _is_nested(updated):
                        store.nested.add(rid)
                    for column in offloaded:
                        self._bump_blob_column(store, column, 1)
                    self._queue_write(store, rid)
                    self._touch(store)
                    total += len(offloaded)
                    changed = True
            if changed:
                self._post_write(name, store)
        return total

    def gc_blobs(self, table: Optional[str] = None) -> int:
        """删除没有任何记录引用的旧 blob 文件，返回删除数。

        更新/删除不会原地改 blob（旧文件保留），需要回收磁盘时调用本方法。
        """
        tables = [self._validate_name(table)] if table else self.list_tables()
        removed = 0
        for name in tables:
            store = self._stores.get(name)
            if store is None:
                store = self._load_store(name)
            store = self._stores.get(name) or store
            if (
                store.pending_write
                or store.pending_delete
                or (
                    store.mode == "snapshot"
                    and (store.generation != store.flushed_gen or store.schema_pending)
                )
            ):
                # 先把待写记录/快照落盘：否则磁盘上的旧版本还引用着旧 blob，
                # 删掉后一旦此时崩溃，重启就会读到缺失的 blob。
                self._flush_table(name, store)
                store = self._stores.get(name) or store
            # 锁序与其余路径一致：先 io_lock 再表锁。刷盘线程可能刚拿着
            # 旧记录快照在写文件，用 inflight_blobs 保护这些引用。
            with store.io_lock:
                with self._lock(name):
                    if store.pending_write or store.pending_delete:
                        continue  # 有更新的写入，保守跳过，下次再回收
                    if store.mode == "snapshot" and (
                        store.generation != store.flushed_gen or store.schema_pending
                    ):
                        continue
                    referenced = set(store.inflight_blobs)
                    for record in store.records.values():
                        for value in record.values():
                            if _is_blob_ref(value):
                                referenced.add(value[_BLOB_KEY])
                    blobs = self._blobs_path(name)
                    if not blobs.is_dir():
                        continue
                    for path in blobs.iterdir():
                        if path.is_file() and path.suffix == ".blob" and path.name not in referenced:
                            try:
                                path.unlink()
                                removed += 1
                            except OSError:
                                pass
        return removed

    def drop_table(self, table: str) -> bool:
        table = self._validate_name(table)
        with self._lock(table):
            existed = self._is_known(table)
            store = self._stores.get(table)
        io_lock = store.io_lock if store is not None else None
        if io_lock is not None:
            io_lock.acquire()
        try:
            with self._lock(table):
                self._stores.pop(table, None)
                if self._known is not None:
                    self._known.discard(table)
                self._absent.add(table)
                path = self._table_path(table)
                if not existed and not path.exists():
                    return False
                if path.exists():
                    shutil.rmtree(path)
                return True
        finally:
            if io_lock is not None:
                io_lock.release()

    def delete_database(self) -> bool:
        if not self.root.exists():
            return False
        stores = list(self._stores.values())
        for store in stores:
            store.io_lock.acquire()
        try:
            self._stores.clear()
            self._known = None
            self._absent.clear()
            removed = False
            for path in self.root.iterdir():
                if path.is_dir():
                    shutil.rmtree(path)
                    removed = True
                elif path.is_file():
                    path.unlink()
                    removed = True
            return removed
        finally:
            for store in stores:
                store.io_lock.release()

    # --------------------------------------------------------------- 查询

    def find(
        self,
        table: str,
        query: Optional[Dict[str, Any]] = None,
        sort_by: Optional[str] = None,
        reverse: bool = False,
        limit: Optional[int] = None,
        offset: int = 0,
        resolve_blobs: bool = False,
    ) -> list[Dict[str, Any]]:
        """查询。表锁内取记录引用，导出拷贝在锁外。

        query：等值 {"col": v} 或条件 {"col": {"$gt": v, "$gte": ...,
        "$lt": ..., "$lte": ..., "$eq": ..., "$ne": ..., "$in": [...]}}。
        未知列/未知操作符报错，不静默返回空。
        sort_by 列存在有序索引时窗口移动取前 N，不全表排序。
        blob 字段默认只返回 {"$blob": ...} 链接；resolve_blobs=True 才读文件。
        """
        table = self._validate_name(table)
        with self._lock(table):
            store = self._store_or_none(table)
            if store is None:
                return []
            self._validate_query(store, query, sort_by)
            matched, nested = self._select(store, query, sort_by, reverse, limit, offset)
            if resolve_blobs:
                # 展开 blob 时保持表锁，避免并发 update/gc 删除正在读的文件
                return [self._export(table, record, record["_id"] in nested, True) for record in matched]
        return [self._export(table, record, record["_id"] in nested, False) for record in matched]

    def find_one(
        self,
        table: str,
        query: Dict[str, Any],
        sort_by: Optional[str] = None,
        reverse: bool = False,
        resolve_blobs: bool = False,
    ) -> Optional[Dict[str, Any]]:
        result = self.find(
            table,
            query,
            sort_by=sort_by,
            reverse=reverse,
            limit=1,
            resolve_blobs=resolve_blobs,
        )
        return result[0] if result else None

    def _validate_query(
        self,
        store: _TableStore,
        query: Optional[Dict[str, Any]],
        sort_by: Optional[str],
    ) -> None:
        allowed = set(store.schema["columns"])
        if query:
            for column, cond in query.items():
                if column not in allowed:
                    raise ValueError(f"查询列不存在：{column}")
                if column in store.blob_columns:
                    raise ValueError(f"字段已外置为 blob，不能查询：{column}")
                if isinstance(cond, dict):
                    for op in cond:
                        if op not in _OPS:
                            raise ValueError(f"不支持的操作符：{op}（可用：{sorted(_OPS)}）")
                    if len(cond) != 1 and "$in" in cond:
                        raise ValueError("$in 不能与其他操作符混用")
        if sort_by is not None and sort_by not in allowed:
            raise ValueError(f"排序列不存在：{sort_by}")
        if sort_by is not None and sort_by in store.blob_columns:
            raise ValueError(f"字段已外置为 blob，不能排序：{sort_by}")

    @staticmethod
    def _match(record: Dict[str, Any], column: str, cond: Any) -> bool:
        value = record.get(column)
        if not isinstance(cond, dict):
            return value == cond
        for op, target in cond.items():
            if op == "$eq":
                if value != target:
                    return False
            elif op == "$ne":
                if value == target:
                    return False
            elif op == "$in":
                if value not in target:
                    return False
            else:
                vb, vkey = _sort_value(value)
                tb, tkey = _sort_value(target)
                if vb != tb:  # 类型不同不可比：范围条件视为不匹配
                    return False
                if op == "$gt" and not vkey > tkey:
                    return False
                if op == "$gte" and not vkey >= tkey:
                    return False
                if op == "$lt" and not vkey < tkey:
                    return False
                if op == "$lte" and not vkey <= tkey:
                    return False
        return True

    def _range_window(self, store: _TableStore, column: str, cond: Dict[str, Any]) -> Tuple[int, int]:
        """范围条件换算为有序索引上的 [lo, hi)。"""
        lst = store.order_indexes[column]
        lo, hi = 0, len(lst)
        for op, target in cond.items():
            if op not in _RANGE_OPS:
                continue
            bucket, key = _sort_value(target)
            if op == "$gte":
                lo = max(lo, bisect.bisect_left(lst, (bucket, key, "")))
            elif op == "$gt":
                lo = max(lo, bisect.bisect_right(lst, (bucket, key, _SENTINEL)))
            elif op == "$lte":
                hi = min(hi, bisect.bisect_right(lst, (bucket, key, _SENTINEL)))
            elif op == "$lt":
                hi = min(hi, bisect.bisect_left(lst, (bucket, key, "")))
            elif op == "$eq":
                lo = max(lo, bisect.bisect_left(lst, (bucket, key, "")))
                hi = min(hi, bisect.bisect_right(lst, (bucket, key, _SENTINEL)))
        return lo, hi

    @staticmethod
    def _window(lst: list, offset: int, limit: Optional[int], reverse: bool) -> list:
        """在升序索引上取窗口；reverse 时从尾部数。返回仍为升序片段（reverse 时已倒置）。"""
        if reverse:
            stop = len(lst) - (offset or 0)
            start = max(0, stop - limit) if limit is not None else 0
            return lst[start:stop][::-1]
        start = offset or 0
        stop = start + limit if limit is not None else len(lst)
        return lst[start:stop]

    def _select(
        self,
        store: _TableStore,
        query: Optional[Dict[str, Any]],
        sort_by: Optional[str],
        reverse: bool,
        limit: Optional[int] = None,
        offset: int = 0,
    ):
        """返回 (记录引用列表, nested 集合)。调用方持表锁。"""
        records = store.records
        if limit is not None and limit <= 0:
            return [], store.nested

        # 纯窗口快速路径：无过滤条件 + 排序列有完整有序索引时，
        # 直接对索引切片（O(offset+limit)），绝不物化整表 pool。
        # 此前把物化放在前面，2 万条表每次翻页白建 2 万个引用再扫一遍。
        if query is None and sort_by is not None:
            self._maybe_auto_index(store, sort_by, order=True)
            lst = store.order_indexes.get(sort_by)
            if lst is not None and len(lst) == len(records):
                window = self._window(lst, offset, limit, reverse)
                return (
                    [records[e[2]] for e in window if e[2] in records],
                    store.nested,
                )

        matched: Optional[Set[str]] = None  # None = 尚未被索引收窄（视为全表）
        residual: list[Tuple[str, Any]] = []  # 走不了索引，需逐条过滤的条件

        if query:
            for column, cond in query.items():
                if matched is not None and not matched:
                    break
                if not isinstance(cond, dict):
                    # 等值：走 hash 索引
                    self._maybe_auto_index(store, column, order=False)
                    if column in store.hash_indexes:
                        ids = set(store.hash_indexes[column].get(_hash_key(cond), ()))
                        matched = ids if matched is None else (matched & ids)
                    else:
                        residual.append((column, cond))
                    continue
                if "$in" in cond and len(cond) == 1:
                    self._maybe_auto_index(store, column, order=False)
                    if column in store.hash_indexes:
                        union: Set[str] = set()
                        for value in cond["$in"]:
                            union |= store.hash_indexes[column].get(_hash_key(value), set())
                        matched = union if matched is None else (matched & union)
                    else:
                        residual.append((column, cond))
                    continue
                range_ops = {op: v for op, v in cond.items() if op in _RANGE_OPS}
                other_ops = {op: v for op, v in cond.items() if op not in _RANGE_OPS}
                if range_ops:
                    self._maybe_auto_index(store, column, order=True)
                    if column in store.order_indexes:
                        lo, hi = self._range_window(store, column, range_ops)
                        ids = {e[2] for e in store.order_indexes[column][lo:hi]}
                        matched = ids if matched is None else (matched & ids)
                        if other_ops:  # $ne 等未覆盖部分仍需逐条过滤
                            residual.append((column, other_ops))
                        continue
                residual.append((column, cond))

        if matched is None:
            pool = list(records.values())
        else:
            pool = [records[rid] for rid in matched if rid in records]
        if residual:
            pool = [r for r in pool if all(self._match(r, column, cond) for column, cond in residual)]
        if not pool:
            return [], store.nested
        filtered = matched is not None or bool(residual)

        if limit is not None and limit <= 0:
            return [], store.nested
        cap = (offset or 0) + (limit if limit is not None else len(pool))

        if sort_by is not None:
            self._maybe_auto_index(store, sort_by, order=True)
            lst = store.order_indexes.get(sort_by)
            if lst is not None:
                missing = [r for r in pool if sort_by not in r]  # 缺列者排最前
                if not filtered and not missing:
                    # 无过滤且全部记录都含排序列：纯窗口切片，O(offset+limit)
                    if reverse:
                        stop = len(lst) - offset
                        start = max(0, stop - limit) if limit is not None else 0
                        window = lst[start:stop][::-1]
                    else:
                        start = offset
                        stop = start + limit if limit is not None else len(lst)
                        window = lst[start:stop]
                    return (
                        [records[e[2]] for e in window if e[2] in records],
                        store.nested,
                    )
                # 有过滤/有缺列记录：沿索引方向扫，命中才计数，攒够 cap 提前停止
                want_ids = {r["_id"] for r in pool}
                picked: list[Dict[str, Any]] = []
                seq = range(len(lst) - 1, -1, -1) if reverse else range(len(lst))
                for idx in seq:
                    rid = lst[idx][2]
                    if rid not in want_ids:
                        continue
                    picked.append(records[rid])
                    if len(picked) + len(missing) >= cap:
                        break
                pool = picked + missing[::-1] if reverse else missing + picked
            else:  # 小表未建 order 索引：退回整列表排序
                pool.sort(key=lambda r: _sort_value(r.get(sort_by)), reverse=reverse)

        if offset or limit is not None:
            pool = pool[offset : offset + limit] if limit is not None else pool[offset:]
        return pool, store.nested

    # ------------------------------------------------------------- 缓存

    def clear_cache(self, table: Optional[str] = None) -> None:
        """先落盘再丢弃内存副本，下次访问从磁盘重新加载。"""
        self.flush(table)
        with self._global_lock:
            if table is None:
                self._stores.clear()
                self._cache_hits = 0
                self._cache_misses = 0
            else:
                self._stores.pop(self._validate_name(table), None)

    def reload(self, table: Optional[str] = None) -> None:
        self.clear_cache(table)
        if table is None:
            for name in self.list_tables():
                self._load_store(name)
        else:
            self._load_store(self._validate_name(table))

    def cache_stats(self) -> Dict[str, int]:
        return {
            "hits": self._cache_hits,
            "misses": self._cache_misses,
            "entries": len(self._stores),
            "records": sum(len(s.records) for s in self._stores.values()),
            "logical_writes": self._writes,
            "disk_writes": self._disk_writes,
            "pending": sum(
                len(s.pending_write) + len(s.pending_delete) + (1 if s.generation != s.flushed_gen else 0)
                for s in self._stores.values()
            ),
        }

    # --------------------------------------------------------------- 工具

    def _read_json(self, path: Path) -> Dict[str, Any]:
        try:
            with path.open("rb") as file:
                return _loads(file.read())
        except ValueError as error:
            raise ValueError(f"JSON 文件无效：{path}") from error

    @staticmethod
    def _atomic_write_bytes(path: Path, blob: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(f"{path.name}.{os.getpid()}.{_next_tmp_id()}.tmp")
        try:
            with temp.open("wb") as file:
                file.write(blob)
                file.flush()
            temp.replace(path)
        finally:
            if temp.exists():
                try:
                    temp.unlink()
                except OSError:
                    pass

    @classmethod
    def _atomic_write_json(cls, path: Path, data: Any) -> None:
        cls._atomic_write_bytes(path, _dumps(data, indent=True))

    @classmethod
    def _unique_value(cls, value: Any) -> str:
        return cls._fingerprint(value)


def _json_key(key: Any):
    """schema.json 里存回的键保持 JSON 原生类型（str/int/float/bool/None 均可哈希）。"""
    return key
