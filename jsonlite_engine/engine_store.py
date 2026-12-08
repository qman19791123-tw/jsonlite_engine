"""在 v0.1 引擎上兼容旧 JsonDatabase 的业务 API。

论坛、图书馆业务层目前依赖：
create_table / add_column / create_index / set_unique_columns
insert / get / update / delete / delete_many
find / find_one / count / read_table / list_indexes
read_blob / gc_blobs / migrate_blobs

这一层把表映射为引擎 collection，把旧记录里的 _id 保留为文档字段，
并在写入时继续把长字符串外置到 blobs/<table>/。这样论坛和图书馆可以
不修改业务逻辑直接切换到新内核。

v0.1 的 find 是全集合扫描 + Python 过滤；索引元数据只用于保护和后续实现，
不参与查询加速。
"""

from __future__ import annotations

import copy
import datetime as _datetime
import json
import pickle
import re
import shutil
import struct
import threading
import time
import uuid
import zlib
from bisect import bisect_left, insort
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Optional

from .engine import JsonEngine
from .engine.files import atomic_write_bytes
from .json_database import JsonDatabase

META_COLLECTION = "__jsonlite_meta__"
BLOB_ROOT = "blobs"
INDEX_ROOT = "indexes"
INDEX_FORMAT = 2
_TABLE_RE = re.compile(r"^[^\s/\\\x00]{1,64}$")
_MISSING = object()


def _is_blob_ref(value: Any) -> bool:
    return isinstance(value, dict) and len(value) == 1 and isinstance(value.get("$blob"), str)


def _sort_value(value: Any) -> tuple[int, Any]:
    if value is None:
        return (0, 0)
    if isinstance(value, bool):
        return (1, int(value))
    if isinstance(value, Decimal):
        return (2, value)
    if isinstance(value, (int, float)):
        try:
            return (2, Decimal(str(value)))
        except Exception:
            return (2, 0)
    if isinstance(value, _datetime.datetime):
        return (3, value.isoformat())
    if isinstance(value, _datetime.date):
        return (3, value.isoformat())
    if isinstance(value, str):
        return (4, value)
    if isinstance(value, uuid.UUID):
        return (5, str(value))
    return (6, json.dumps(value, ensure_ascii=False, sort_keys=True, default=str))


def _match_value(value: Any, cond: Any) -> bool:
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
            if not isinstance(target, (list, tuple, set)) or value not in target:
                return False
        else:
            if op not in ("$gt", "$gte", "$lt", "$lte"):
                raise ValueError(f"不支持的查询操作符：{op}")
            vb, vkey = _sort_value(value)
            tb, tkey = _sort_value(target)
            if vb != tb:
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


def _match(record: dict, column: str, cond: Any) -> bool:
    return _match_value(record.get(column), cond)


def _unique_key(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool:1" if value else "bool:0"
    if isinstance(value, int):
        return f"int:{value}"
    if isinstance(value, float):
        return f"float:{value!r}"
    if isinstance(value, Decimal):
        return f"decimal:{value}"
    if isinstance(value, _datetime.datetime):
        return f"datetime:{value.isoformat()}"
    if isinstance(value, _datetime.date):
        return f"date:{value.isoformat()}"
    if isinstance(value, uuid.UUID):
        return f"uuid:{value}"
    if isinstance(value, str):
        return f"str:{value}"
    return "json:" + json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


class _ColumnIndex:
    """一列的等值索引和/或有序索引，只存值和 doc_id，不缓存文档正文。"""

    def __init__(self, column: str, *, need_eq: bool = True, need_order: bool = True) -> None:
        self.column = column
        self.need_eq = need_eq
        self.need_order = need_order
        self.values: dict[str, Any] = {}
        self.eq: Optional[dict[str, set[str]]] = {} if need_eq else None
        self.ordered: Optional[list[tuple[tuple[int, Any], str]]] = [] if need_order else None

    def remove(self, doc_id: str) -> None:
        if doc_id not in self.values:
            return
        value = self.values.pop(doc_id)
        if self.eq is not None:
            key = _unique_key(value)
            bucket = self.eq.get(key)
            if bucket is not None:
                bucket.discard(doc_id)
                if not bucket:
                    self.eq.pop(key, None)
        if self.ordered is not None:
            entry = (_sort_value(value), doc_id)
            pos = bisect_left(self.ordered, entry)
            if pos < len(self.ordered) and self.ordered[pos] == entry:
                self.ordered.pop(pos)

    def add(self, doc_id: str, document: dict) -> None:
        self.remove(doc_id)
        value = document.get(self.column)
        self.values[doc_id] = value
        if self.eq is not None:
            self.eq.setdefault(_unique_key(value), set()).add(doc_id)
        if self.ordered is not None:
            insort(self.ordered, (_sort_value(value), doc_id))

    def append(self, doc_id: str, document: dict) -> None:
        """批量建索引时只追加，最后统一排序，避免逐条 insort 的 O(n²)。"""
        value = document.get(self.column)
        self.values[doc_id] = value
        if self.eq is not None:
            self.eq.setdefault(_unique_key(value), set()).add(doc_id)
        if self.ordered is not None:
            self.ordered.append((_sort_value(value), doc_id))

    def finalize(self) -> None:
        if self.ordered is not None:
            self.ordered.sort()

    def ensure_order(self) -> None:
        if self.ordered is not None:
            return
        self.ordered = [(_sort_value(value), doc_id) for doc_id, value in self.values.items()]
        self.ordered.sort()

    def matches(self, doc_id: str, cond: Any) -> bool:
        return _match_value(self.values.get(doc_id), cond)


class _TextIndex:
    """标题/摘要/短正文的小写拼接索引，用于无全文引擎时的快速包含搜索。"""

    def __init__(self, columns: Iterable[str]) -> None:
        self.columns = tuple(columns)
        self.values: dict[str, str] = {}

    def remove(self, doc_id: str) -> None:
        self.values.pop(doc_id, None)

    def add(self, doc_id: str, document: dict) -> None:
        parts = []
        for column in self.columns:
            value = document.get(column)
            if isinstance(value, str):
                parts.append(value)
        self.values[doc_id] = " ".join(parts).lower()


class _LongTextIndex:
    """磁盘上的超长正文全文索引，不依赖外部数据库。

    目录结构：
        indexes/fts/<table>/manifest.json
        indexes/fts/<table>/shard-<uuid>.pkl.gz
        indexes/fts/<table>/delta.bin

    shard 是 (doc_id -> text) 和 (bigram -> doc_ids) 的 pickle.gz；
    delta.bin 追加写入最近变更，搜索时叠加在 shard 上。
    只索引超过 blob_threshold 的 content，标题/摘要仍在内存文本索引。
    """

    SHARD_DOCS = 2000

    def __init__(self, root: Path) -> None:
        self.root = root / INDEX_ROOT / "fts"
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.enabled = True

    def _dir(self, table: str) -> Path:
        return self.root / table

    def _manifest_path(self, table: str) -> Path:
        return self._dir(table) / "manifest.json"

    def _manifest(self, table: str) -> dict:
        path = self._manifest_path(table)
        if not path.is_file():
            return {}
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return {}

    def version(self, table: str) -> str:
        with self._lock:
            return str(self._manifest(table).get("version", ""))

    def set_version(self, table: str, version: str) -> None:
        with self._lock:
            manifest = self._manifest(table)
            if not manifest:
                return
            manifest["version"] = str(version)
            self._write_manifest(table, manifest)

    def _write_manifest(self, table: str, manifest: dict) -> None:
        directory = self._dir(table)
        directory.mkdir(parents=True, exist_ok=True)
        atomic_write_bytes(
            self._manifest_path(table),
            json.dumps(manifest, ensure_ascii=False).encode("utf-8"),
        )

    @staticmethod
    def _bigrams(text: str) -> set[str]:
        text = text.lower()
        if len(text) < 2:
            return set()
        return {text[i : i + 2] for i in range(len(text) - 1)}

    def _shard_paths(self, table: str) -> list[Path]:
        directory = self._dir(table)
        if not directory.is_dir():
            return []
        return sorted(directory.glob("shard-*.pkl.gz"))

    def _delta_path(self, table: str) -> Path:
        return self._dir(table) / "delta.bin"

    def _append_delta(self, table: str, doc_id: str, content: Optional[str]) -> None:
        directory = self._dir(table)
        directory.mkdir(parents=True, exist_ok=True)
        raw = pickle.dumps((doc_id, content), protocol=5)
        with open(self._delta_path(table), "ab") as handle:
            handle.write(struct.pack("<I", len(raw)))
            handle.write(raw)
            handle.flush()

    def _read_delta(self, table: str) -> dict[str, Optional[str]]:
        path = self._delta_path(table)
        if not path.is_file():
            return {}
        result: dict[str, Optional[str]] = {}
        with open(path, "rb") as handle:
            while True:
                head = handle.read(4)
                if len(head) < 4:
                    break
                size = struct.unpack("<I", head)[0]
                if size > 64 * 1024 * 1024:
                    break
                raw = handle.read(size)
                if len(raw) < size:
                    break
                try:
                    doc_id, content = pickle.loads(raw)
                except Exception:
                    break
                result[str(doc_id)] = content
        return result

    def update(self, table: str, doc_id: str, content: Optional[str], version: str) -> None:
        with self._lock:
            self._append_delta(table, doc_id, content)

    def remove(self, table: str, doc_id: str, version: str) -> None:
        self.update(table, doc_id, None, version)

    def clear_table(self, table: str) -> None:
        with self._lock:
            shutil.rmtree(self._dir(table), ignore_errors=True)

    def _write_shard(self, directory: Path, chunk: list[tuple[str, str]]) -> str:
        doc_map = {doc_id: text for doc_id, text in chunk}
        postings: dict[str, set[str]] = {}
        for doc_id, text in chunk:
            for token in self._bigrams(text):
                postings.setdefault(token, set()).add(doc_id)
        shard_name = f"shard-{uuid.uuid4().hex}.pkl.gz"
        payload = zlib.compress(
            pickle.dumps({"docs": doc_map, "postings": postings}, protocol=5),
            3,
        )
        atomic_write_bytes(directory / shard_name, payload)
        return shard_name

    def rebuild(self, table: str, documents: Iterable[tuple[str, str]], version: str) -> None:
        directory = self._dir(table)
        directory.mkdir(parents=True, exist_ok=True)
        new_shards: list[str] = []
        chunk: list[tuple[str, str]] = []
        for document in documents:
            chunk.append(document)
            if len(chunk) >= self.SHARD_DOCS:
                new_shards.append(self._write_shard(directory, chunk))
                chunk = []
        if chunk:
            new_shards.append(self._write_shard(directory, chunk))
        manifest = {"format": 1, "version": str(version), "shards": new_shards}
        self._write_manifest(table, manifest)
        try:
            self._delta_path(table).unlink(missing_ok=True)
        except OSError:
            pass
        active = set(new_shards) | {"manifest.json", "delta.bin"}
        for path in directory.iterdir():
            if path.is_file() and path.name not in active:
                try:
                    path.unlink()
                except OSError:
                    pass

    def _load_shard(self, path: Path) -> dict:
        try:
            return pickle.loads(zlib.decompress(path.read_bytes()))
        except Exception:
            return {"docs": {}, "postings": {}}

    def _search_text(
        self,
        keyword: str,
        docs: dict[str, str],
        postings: dict[str, set[str]],
        overrides: dict[str, Optional[str]],
    ) -> set[str]:
        keyword = keyword.lower()
        if not keyword:
            return set()
        candidates: Optional[set[str]] = None
        tokens = self._bigrams(keyword)
        if tokens:
            for token in tokens:
                ids = postings.get(token, set())
                candidates = set(ids) if candidates is None else candidates & ids
                if not candidates:
                    return set()
        if candidates is None:
            candidates = set(docs)
        matched: set[str] = set()
        for doc_id in candidates:
            if doc_id in overrides:
                continue
            text = docs.get(doc_id)
            if text is not None and keyword in text.lower():
                matched.add(doc_id)
        return matched

    def search(self, table: str, keyword: str) -> set[str]:
        with self._lock:
            manifest = self._manifest(table)
            keyword = str(keyword or "").strip().lower()
            if not keyword:
                return set()
            overrides = self._read_delta(table)
            if not manifest and not overrides:
                return set()
            matched: set[str] = set()
            for name in manifest.get("shards", []):
                path = self._dir(table) / name
                if not path.is_file():
                    continue
                shard = self._load_shard(path)
                matched |= self._search_text(
                    keyword,
                    shard.get("docs", {}),
                    shard.get("postings", {}),
                    overrides,
                )
            for doc_id, text in overrides.items():
                if text is not None and keyword in text.lower():
                    matched.add(doc_id)
            return matched

    def close(self) -> None:
        pass


class JsonEngineStore:
    """旧 JsonDatabase API 的兼容层。"""

    def __init__(
        self,
        root: str | Path = "database",
        *,
        blob_threshold: int = 150,
        cache_bytes: int = 64 * 1024 * 1024,
        memtable_bytes: int = 8 * 1024 * 1024,
        sync_writes: bool = True,
        compact_segments: int = 8,
    ) -> None:
        self.root = Path(root).expanduser().resolve()
        self.blob_threshold = blob_threshold
        self.blob_dir = BLOB_ROOT
        self.layout = "engine"
        self.cache_bytes = cache_bytes
        self.memtable_bytes = memtable_bytes
        self.sync_writes = sync_writes
        self.compact_segments = compact_segments
        self.engine = JsonEngine(
            self.root,
            cache_bytes=cache_bytes,
            memtable_bytes=memtable_bytes,
            sync_writes=sync_writes,
            compact_segments=compact_segments,
        )
        self._index_lock = threading.RLock()
        self._long_text = _LongTextIndex(self.root)
        self._indexes: dict[str, dict[str, _ColumnIndex]] = {}
        self._text_indexes: dict[str, _TextIndex] = {}
        self._index_plans: dict[str, set[str]] = {}
        self._order_plans: dict[str, set[str]] = {}
        self._text_plans: dict[str, tuple[str, ...]] = {}
        self._all_ids: dict[str, dict[str, None]] = {}
        self._index_versions: dict[str, str] = {}
        self._dirty_indexes: set[str] = set()
        self._warming: set[str] = set()
        self._warm_threads: list[threading.Thread] = []
        self._saver_stop = threading.Event()
        self._saver_thread: Optional[threading.Thread] = None
        self._meta: dict[str, dict] = self._load_meta()
        if not self._meta and self.engine.stats()["documents"] == 0:
            self._migrate_legacy()
            self._meta = self._load_meta()
        self._load_index_snapshots()
        self._start_index_saver()

    # ------------------------------------------------------------ 元数据

    def _load_meta(self) -> dict[str, dict]:
        result: dict[str, dict] = {}
        for table, document in self.engine.iter_documents(META_COLLECTION):
            if isinstance(document, dict):
                result[table] = document
        return result

    def _write_meta(self, table: str, schema: dict) -> None:
        self.engine.put(META_COLLECTION, table, schema)
        self._meta[table] = schema

    @staticmethod
    def _validate_table(table: str) -> str:
        table = str(table or "").strip()
        if not _TABLE_RE.match(table):
            raise ValueError("表名只能包含非空白字符，长度 1-64")
        if table in (META_COLLECTION, "segments", "wal", "manifest"):
            raise ValueError(f"保留表名：{table}")
        return table

    def _schema(self, table: str) -> Optional[dict]:
        schema = self._meta.get(table)
        return copy.deepcopy(schema) if schema else None

    def _require_schema(self, table: str) -> dict:
        schema = self._meta.get(table)
        if schema is None:
            raise LookupError(f"表不存在：{table}")
        return schema

    def set_index_plan(self, table: str, columns: Iterable[str]) -> None:
        """声明常用查询/排序列；第一次查询时一次扫描建好这些索引。"""
        self._index_plans[table] = {str(column) for column in columns if str(column).strip()}

    def set_order_plan(self, table: str, columns: Iterable[str]) -> None:
        """声明只用于排序的列，避免为它们额外保存等值索引。"""
        self._order_plans[table] = {str(column) for column in columns if str(column).strip()}

    def set_text_plan(self, table: str, columns: Iterable[str]) -> None:
        """声明搜索列，和二级索引在同一次扫描中建立。"""
        self._text_plans[table] = tuple(str(column) for column in columns if str(column).strip())

    def _index_file(self, table: str) -> Path:
        return self.root / INDEX_ROOT / f"{table}.pkl.gz"

    def _save_indexes(self, table: Optional[str] = None) -> None:
        tables = [table] if table else list(self._indexes)
        for name in tables:
            with self._index_lock:
                indexes = self._indexes.get(name)
                text_index = self._text_indexes.get(name)
                ids = self._all_ids.get(name)
                if indexes is None and text_index is None:
                    continue
                snapshot = {
                    "format": INDEX_FORMAT,
                    "table": name,
                    "version": self.engine.collection_digest(name),
                    "indexes": {
                        column: {
                            "need_eq": index.need_eq,
                            "need_order": index.need_order,
                            "values": index.values,
                            "eq": index.eq,
                            "ordered": index.ordered,
                        }
                        for column, index in (indexes or {}).items()
                    },
                    "text": (
                        {
                            "columns": list(text_index.columns),
                            "values": text_index.values,
                        }
                        if text_index is not None
                        else None
                    ),
                    "all_ids": list(ids or {}),
                }
                payload = zlib.compress(pickle.dumps(snapshot, protocol=5), 3)
                version = snapshot["version"]
            self._index_file(name).parent.mkdir(parents=True, exist_ok=True)
            atomic_write_bytes(self._index_file(name), payload)
            self._index_versions[name] = version
            self._dirty_indexes.discard(name)
            self._long_text.set_version(name, version)

    def _load_index_snapshots(self) -> None:
        directory = self.root / INDEX_ROOT
        if not directory.is_dir():
            return
        for temp in directory.glob("*.tmp"):
            try:
                temp.unlink()
            except OSError:
                pass
        for path in directory.glob("*.pkl.gz"):
            table = path.name[: -len(".pkl.gz")]
            if table not in self._meta:
                continue
            try:
                snapshot = pickle.loads(zlib.decompress(path.read_bytes()))
                if snapshot.get("format") != INDEX_FORMAT:
                    continue
                self._restore_index_snapshot(table, snapshot)
            except Exception:
                continue

    def _restore_index_snapshot(self, table: str, snapshot: dict) -> None:
        with self._index_lock:
            indexes: dict[str, _ColumnIndex] = {}
            for column, data in snapshot.get("indexes", {}).items():
                index = _ColumnIndex(
                    column,
                    need_eq=bool(data.get("need_eq", True)),
                    need_order=bool(data.get("need_order", True)),
                )
                index.values = data.get("values", {})
                index.eq = data.get("eq") if index.need_eq else None
                index.ordered = data.get("ordered") if index.need_order else None
                indexes[column] = index
            self._indexes[table] = indexes
            text_data = snapshot.get("text")
            if text_data:
                text_index = _TextIndex(text_data.get("columns", ()))
                text_index.values = text_data.get("values", {})
                self._text_indexes[table] = text_index
            self._all_ids[table] = {doc_id: None for doc_id in snapshot.get("all_ids", [])}
            self._index_versions[table] = str(snapshot.get("version", ""))

    def _start_index_saver(self) -> None:
        def loop() -> None:
            while not self._saver_stop.wait(30):
                for table in list(self._dirty_indexes):
                    try:
                        self._save_indexes(table)
                    except Exception:
                        pass

        self._saver_thread = threading.Thread(target=loop, name="jsonlite_engine-index-saver", daemon=True)
        self._saver_thread.start()

    def start_warmup(self, background: bool = True) -> None:
        """加载/重建索引；后台模式不阻塞调用方。"""
        for table in list(self._meta):
            plan = self._index_plans.get(table, set())
            text_plan = self._text_plans.get(table)
            if not plan and not text_plan:
                continue
            current = self.engine.collection_digest(table)
            loaded = self._index_versions.get(table, "")
            loaded_columns = set(self._indexes.get(table, {}))
            text_ok = (not text_plan) or (
                table in self._text_indexes and self._text_indexes[table].columns == tuple(text_plan)
            )
            fts_ok = (
                not text_plan
                or "content" not in text_plan
                or not self._long_text.enabled
                or self._long_text.version(table) == current
            )
            if loaded == current and plan.issubset(loaded_columns) and text_ok and fts_ok:
                continue
            if background:
                thread = threading.Thread(
                    target=self._warm_table,
                    args=(table,),
                    name=f"jsonlite_engine-warm-{table}",
                    daemon=True,
                )
                self._warm_threads.append(thread)
                thread.start()
            else:
                self._warm_table(table)

    def wait_warmup(self, timeout: Optional[float] = None) -> None:
        """等待当前后台预热线程结束（测试/优雅关闭用）。"""
        deadline = None if timeout is None else time.monotonic() + timeout
        for thread in list(self._warm_threads):
            remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
            thread.join(timeout=remaining)
        self._warm_threads = [t for t in self._warm_threads if t.is_alive()]

    def _warm_table(self, table: str) -> None:
        if table in self._warming:
            return
        self._warming.add(table)
        try:
            plan = set(self._index_plans.get(table, set()))
            order_columns = set(self._order_plans.get(table, set()))
            text_columns = self._text_plans.get(table)
            for _attempt in range(3):
                started = self.engine.collection_digest(table)
                indexes = {
                    column: _ColumnIndex(
                        column,
                        need_eq=column not in order_columns,
                        need_order=column in order_columns,
                    )
                    for column in plan
                }
                text_index = _TextIndex(text_columns) if text_columns else None
                all_ids = {doc_id: None for doc_id in self.engine.doc_ids(table)}
                long_docs: list[tuple[str, str]] = []
                for doc_id, document in self.engine.iter_documents(table, copy_result=False):
                    for index in indexes.values():
                        index.append(doc_id, document)
                    if text_index is not None:
                        text_index.add(doc_id, document)
                    if text_columns and "content" in text_columns:
                        long_text = self._long_text_content(table, doc_id, document)
                        if long_text:
                            long_docs.append((doc_id, long_text))
                for index in indexes.values():
                    index.finalize()
                finished = self.engine.collection_digest(table)
                if started != finished:
                    continue
                with self._index_lock:
                    self._indexes[table] = indexes
                    self._all_ids[table] = all_ids
                    if text_index is not None:
                        self._text_indexes[table] = text_index
                    self._index_versions[table] = finished
                self._long_text.rebuild(table, long_docs, finished)
                self._save_indexes(table)
                break
        finally:
            self._warming.discard(table)

    def _ensure_all_ids(self, table: str) -> dict[str, None]:
        ids = self._all_ids.get(table)
        if ids is None:
            ids = {doc_id: None for doc_id in self.engine.doc_ids(table)}
            self._all_ids[table] = ids
        return ids

    def _ensure_indexes(self, table: str, columns: Iterable[str]) -> None:
        with self._index_lock:
            wanted = {column for column in columns if column}
            wanted.update(self._index_plans.get(table, set()))
            wanted.discard("_id")
            text_columns = self._text_plans.get(table)
            build_text = bool(text_columns) and table not in self._text_indexes
            table_indexes = self._indexes.setdefault(table, {})
            missing = [column for column in wanted if column not in table_indexes]
            self._ensure_all_ids(table)
            if not missing and not build_text:
                return
            order_columns = self._order_plans.get(table, set())
            for column in missing:
                table_indexes[column] = _ColumnIndex(
                    column,
                    need_eq=column not in order_columns,
                    need_order=column in order_columns,
                )
            text_index = _TextIndex(text_columns) if build_text and text_columns else None
            for doc_id, document in self.engine.iter_documents(table, copy_result=False):
                for column in missing:
                    table_indexes[column].append(doc_id, document)
                if text_index is not None:
                    text_index.add(doc_id, document)
            for column in missing:
                table_indexes[column].finalize()
            if text_index is not None:
                self._text_indexes[table] = text_index
            self._dirty_indexes.add(table)
            self._save_indexes(table)

    def _ensure_text_index(self, table: str, columns: Iterable[str]) -> _TextIndex:
        with self._index_lock:
            columns = tuple(str(column) for column in columns)
            index = self._text_indexes.get(table)
            if index is not None and index.columns == columns:
                return index
            index = _TextIndex(columns)
            for doc_id, document in self.engine.iter_documents(table, copy_result=False):
                index.add(doc_id, document)
            self._text_indexes[table] = index
            self._dirty_indexes.add(table)
            self._save_indexes(table)
            return index

    def _long_text_content(self, table: str, doc_id: str, document: dict) -> Optional[str]:
        content = document.get("content")
        if _is_blob_ref(content):
            path = self._blob_path(table, content["$blob"])
            try:
                content = path.read_text(encoding="utf-8")
            except FileNotFoundError:
                return None
        if not isinstance(content, str):
            return None
        threshold = self.blob_threshold or 500
        return content if len(content) > threshold else None

    def _index_add(self, table: str, doc_id: str, document: dict) -> None:
        with self._index_lock:
            ids = self._all_ids.get(table)
            if ids is not None:
                ids[doc_id] = None
            for index in self._indexes.get(table, {}).values():
                index.add(doc_id, document)
            text_index = self._text_indexes.get(table)
            if text_index is not None:
                text_index.add(doc_id, document)
            self._dirty_indexes.add(table)
        if self._text_plans.get(table) and "content" in self._text_plans[table]:
            self._long_text.update(
                table,
                doc_id,
                self._long_text_content(table, doc_id, document),
                "",
            )

    def _index_remove(self, table: str, doc_id: str) -> None:
        with self._index_lock:
            ids = self._all_ids.get(table)
            if ids is not None:
                ids.pop(doc_id, None)
            for index in self._indexes.get(table, {}).values():
                index.remove(doc_id)
            text_index = self._text_indexes.get(table)
            if text_index is not None:
                text_index.remove(doc_id)
            self._dirty_indexes.add(table)
        if self._text_plans.get(table) and "content" in self._text_plans[table]:
            self._long_text.remove(table, doc_id, "")

    def _index_update(self, table: str, doc_id: str, document: dict) -> None:
        with self._index_lock:
            for index in self._indexes.get(table, {}).values():
                index.add(doc_id, document)
            text_index = self._text_indexes.get(table)
            if text_index is not None:
                text_index.add(doc_id, document)
            self._dirty_indexes.add(table)
        if self._text_plans.get(table) and "content" in self._text_plans[table]:
            self._long_text.update(
                table,
                doc_id,
                self._long_text_content(table, doc_id, document),
                "",
            )

    def _drop_indexes(self, table: Optional[str] = None) -> None:
        with self._index_lock:
            if table is None:
                self._indexes.clear()
                self._text_indexes.clear()
                self._all_ids.clear()
                self._index_versions.clear()
                self._dirty_indexes.clear()
            else:
                self._indexes.pop(table, None)
                self._text_indexes.pop(table, None)
                self._all_ids.pop(table, None)
                self._index_versions.pop(table, None)
                self._dirty_indexes.discard(table)

    def _candidate_ids(self, table: str, query: dict) -> set[str]:
        indexes = self._indexes.get(table, {})
        candidate: Optional[set[str]] = None
        for column, cond in query.items():
            index = indexes.get(column)
            if index is None:
                continue
            reduction: Optional[set[str]] = None
            if index.eq is not None:
                if isinstance(cond, dict):
                    if set(cond) == {"$eq"}:
                        reduction = set(index.eq.get(_unique_key(cond["$eq"]), ()))
                    elif set(cond) == {"$in"}:
                        target = cond["$in"]
                        if isinstance(target, (list, tuple, set)):
                            reduction = set()
                            for value in target:
                                reduction |= index.eq.get(_unique_key(value), set())
                    elif set(cond) == {"$ne"}:
                        reduction = None
                else:
                    reduction = set(index.eq.get(_unique_key(cond), ()))
            if reduction is not None:
                candidate = reduction if candidate is None else candidate & reduction
        if candidate is None:
            candidate = set(self._all_ids.get(table, {}))
        for column, cond in query.items():
            index = indexes.get(column)
            if index is None:
                continue
            candidate = {doc_id for doc_id in candidate if index.matches(doc_id, cond)}
        return candidate

    def _page_ids(
        self,
        table: str,
        candidate: set[str],
        *,
        sort_by: Optional[str],
        reverse: bool,
        offset: int,
        limit: Optional[int],
    ) -> list[str]:
        offset = max(0, int(offset))
        if limit is not None:
            limit = max(0, int(limit))
            if limit == 0:
                return []
        if sort_by is not None:
            index = self._indexes[table][sort_by]
            index.ensure_order()
            ordered = reversed(index.ordered) if reverse else index.ordered
            page: list[str] = []
            skipped = 0
            for _sort_value, doc_id in ordered:
                if doc_id not in candidate:
                    continue
                if skipped < offset:
                    skipped += 1
                    continue
                page.append(doc_id)
                if limit is not None and len(page) >= limit:
                    break
            return page
        ids = self._all_ids.get(table, {})
        ordered_ids = reversed(list(ids)) if reverse else ids
        page = []
        skipped = 0
        for doc_id in ordered_ids:
            if doc_id not in candidate:
                continue
            if skipped < offset:
                skipped += 1
                continue
            page.append(doc_id)
            if limit is not None and len(page) >= limit:
                break
        return page

    def _fetch(self, table: str, doc_ids: Iterable[str], resolve_blobs: bool) -> list[dict]:
        records = []
        for doc_id in doc_ids:
            document = self.get(table, doc_id, resolve_blobs=resolve_blobs)
            if document is not None:
                records.append(document)
        return records

    # ------------------------------------------------------------ 表结构

    def create_table(self, table: str, columns: Iterable[str], unique_columns: Iterable[str] = ()) -> dict:
        table = self._validate_table(table)
        columns = list(dict.fromkeys(str(column).strip() for column in columns if str(column).strip()))
        unique = list(dict.fromkeys(str(column).strip() for column in unique_columns if str(column).strip()))
        unknown = set(unique) - set(columns)
        if unknown:
            raise ValueError(f"唯一字段不属于表列：{sorted(unknown)}")
        existing = self._meta.get(table)
        if existing is not None:
            if unique:
                self.set_unique_columns(table, unique)
            return self.read_table(table)
        schema = {
            "table": table,
            "columns": columns,
            "unique_columns": unique,
            "indexes": {"hash": [], "order": []},
        }
        self._write_meta(table, schema)
        return self.read_table(table)

    def add_column(self, table: str, column: str) -> dict:
        table = self._validate_table(table)
        schema = self._require_schema(table)
        column = str(column or "").strip()
        if not column:
            raise ValueError("列名不能为空")
        if column not in schema["columns"]:
            schema = copy.deepcopy(schema)
            schema["columns"].append(column)
            self._write_meta(table, schema)
        return self.read_table(table)

    def set_unique_columns(self, table: str, unique_columns: Iterable[str]) -> dict:
        table = self._validate_table(table)
        schema = copy.deepcopy(self._require_schema(table))
        unique = list(dict.fromkeys(str(column).strip() for column in unique_columns if str(column).strip()))
        unknown = set(unique) - set(schema["columns"])
        if unknown:
            raise ValueError(f"唯一字段不属于表列：{sorted(unknown)}")
        self._check_unique_existing(table, unique)
        schema["unique_columns"] = unique
        self._write_meta(table, schema)
        return self.read_table(table)

    def _check_unique_existing(self, table: str, columns: Iterable[str]) -> None:
        for column in columns:
            seen: dict[str, str] = {}
            for doc_id, document in self.engine.iter_documents(table):
                if column not in document:
                    continue
                key = _unique_key(document[column])
                if key in seen:
                    raise ValueError(f"字段 {column} 的值重复：{document[column]!r}")
                seen[key] = doc_id

    def create_index(self, table: str, column: str, order: bool = True) -> dict:
        table = self._validate_table(table)
        schema = copy.deepcopy(self._require_schema(table))
        column = str(column or "").strip()
        if column not in schema["columns"]:
            raise ValueError(f"列不存在：{column}")
        indexes = schema.setdefault("indexes", {"hash": [], "order": []})
        if column not in indexes.setdefault("hash", []):
            indexes["hash"].append(column)
        if order and column not in indexes.setdefault("order", []):
            indexes["order"].append(column)
        self._write_meta(table, schema)
        kinds = ["hash"] + (["order"] if order else [])
        return {"table": table, "column": column, "type": "+".join(kinds)}

    def list_indexes(self, table: str) -> dict:
        schema = self._require_schema(table)
        indexes = schema.get("indexes", {})
        hash_columns = list(indexes.get("hash", []))
        order_columns = list(indexes.get("order", []))
        counts: dict[str, int] = {}
        if hash_columns or order_columns:
            for _doc_id, document in self.engine.iter_documents(table):
                for column in set(hash_columns) | set(order_columns):
                    if column in document:
                        counts[column] = counts.get(column, 0) + 1
        return {
            "hash": {column: counts.get(column, 0) for column in hash_columns},
            "order": {column: counts.get(column, 0) for column in order_columns},
        }

    def column_names(self, table: str) -> list[str]:
        """只返回 schema 列名，不扫描文档。"""
        return list(self._require_schema(table).get("columns", []))

    def read_table(self, table: str) -> dict:
        schema = copy.deepcopy(self._require_schema(table))
        indexes = schema.get("indexes", {})
        return {
            "table": table,
            "columns": list(schema.get("columns", [])),
            "unique_columns": list(schema.get("unique_columns", [])),
            "count": self.engine.count(table),
            "indexed_columns": {
                "hash": list(indexes.get("hash", [])),
                "order": list(indexes.get("order", [])),
            },
            "blob_columns": self._blob_columns(table),
        }

    def list_tables(self) -> list[str]:
        return sorted(self._meta)

    def has_table(self, table: str) -> bool:
        return str(table) in self._meta

    def drop_table(self, table: str) -> bool:
        table = self._validate_table(table)
        if table not in self._meta:
            return False
        while True:
            page = self.engine.scan(table, limit=1000)
            if not page:
                break
            with self.engine.transaction() as tx:
                for doc_id, _document in page:
                    tx.delete(table, doc_id)
        with self.engine.transaction() as tx:
            tx.delete(META_COLLECTION, table)
        self._meta.pop(table, None)
        self._drop_indexes(table)
        self._long_text.clear_table(table)
        try:
            self._index_file(table).unlink(missing_ok=True)
        except OSError:
            pass
        shutil.rmtree(self.root / BLOB_ROOT / table, ignore_errors=True)
        return True

    def table_size(self, table: str) -> int:
        return self.engine.count(self._validate_table(table))

    # ------------------------------------------------------------ 文档

    def _prepare_for_write(self, table: str, document: dict, existing_id: Optional[str] = None) -> dict:
        schema = self._require_schema(table)
        allowed = set(schema.get("columns", []))
        unknown = set(document) - allowed - {"_id"}
        if unknown:
            raise ValueError(f"未知列：{sorted(unknown)}")
        doc = copy.deepcopy(document)
        doc_id = str(doc.get("_id") or existing_id or uuid.uuid4())
        if existing_id is not None and doc_id != existing_id:
            raise ValueError("_id 不可修改")
        doc["_id"] = doc_id
        self._externalize(table, doc, schema)
        return doc

    def _check_unique(self, table: str, document: dict, exclude_id: Optional[str] = None) -> None:
        schema = self._require_schema(table)
        for column in schema.get("unique_columns", []):
            if column not in document:
                continue
            target = _unique_key(document[column])
            for doc_id, other in self.engine.iter_documents(table):
                if doc_id == exclude_id or column not in other:
                    continue
                if _unique_key(other[column]) == target:
                    raise ValueError(f"字段 {column} 的值重复：{document[column]!r}")

    def insert(self, table: str, document: dict) -> dict:
        table = self._validate_table(table)
        self._require_schema(table)
        if not isinstance(document, dict):
            raise ValueError("记录必须是 JSON 对象")
        doc = copy.deepcopy(document)
        doc_id = str(doc.get("_id") or uuid.uuid4())
        doc["_id"] = doc_id
        if self.engine.exists(table, doc_id):
            raise ValueError(f"记录已存在：{doc_id}")
        self._check_unique(table, doc)
        doc = self._prepare_for_write(table, doc)
        self.engine.put(table, doc_id, doc)
        self._index_add(table, doc_id, doc)
        return copy.deepcopy(doc)

    def get(self, table: str, record_id: str, resolve_blobs: bool = False) -> Optional[dict]:
        table = str(table)
        if table not in self._meta or not record_id:
            return None
        document = self.engine.get(table, str(record_id))
        if document is None:
            return None
        document = copy.deepcopy(document)
        document.setdefault("_id", str(record_id))
        if resolve_blobs:
            self._resolve_record(table, document)
        return document

    def update(self, table: str, record_id: str, changes: dict) -> Optional[dict]:
        table = str(table)
        if table not in self._meta or not record_id:
            return None
        if not isinstance(changes, dict):
            raise ValueError("changes 必须是 JSON 对象")
        existing = self.engine.get(table, str(record_id))
        if existing is None:
            return None
        schema = self._require_schema(table)
        allowed = set(schema.get("columns", []))
        unknown = set(changes) - allowed - {"_id"}
        if unknown:
            raise ValueError(f"未知列：{sorted(unknown)}")
        merged = copy.deepcopy(existing)
        merged.update(copy.deepcopy(changes))
        merged["_id"] = str(record_id)
        self._check_unique(table, merged, exclude_id=str(record_id))
        merged = self._prepare_for_write(table, merged, existing_id=str(record_id))
        self.engine.put(table, str(record_id), merged)
        self._index_update(table, str(record_id), merged)
        return copy.deepcopy(merged)

    def delete(self, table: str, record_id: str) -> bool:
        table = str(table)
        if table not in self._meta or not record_id:
            return False
        deleted = self.engine.delete(table, str(record_id))
        if deleted:
            self._index_remove(table, str(record_id))
        return deleted

    def delete_many(self, table: str, query: dict) -> int:
        table = str(table)
        if table not in self._meta:
            return 0
        records = self.find(table, query or None)
        if not records:
            return 0
        with self.engine.transaction() as tx:
            for record in records:
                tx.delete(table, record["_id"])
        for record in records:
            self._index_remove(table, record["_id"])
        return len(records)

    # ------------------------------------------------------------ 查询

    def _validate_find_args(self, table: str, query: Optional[dict], sort_by: Optional[str]) -> set[str]:
        schema = self._meta[table]
        columns = set(schema.get("columns", []))
        if query:
            if not isinstance(query, dict):
                raise ValueError("查询条件必须是对象")
            unknown = set(query) - columns
            if unknown:
                raise ValueError(f"查询列不存在：{sorted(unknown)}")
        if sort_by is not None and sort_by not in columns:
            raise ValueError(f"排序列不存在：{sort_by}")
        return columns

    def find(
        self,
        table: str,
        query: Optional[dict] = None,
        *,
        sort_by: Optional[str] = None,
        reverse: bool = False,
        limit: Optional[int] = None,
        offset: int = 0,
        resolve_blobs: bool = False,
    ) -> list[dict]:
        with self._index_lock:
            table = str(table)
            if table not in self._meta:
                return []
            self._validate_find_args(table, query, sort_by)
            query = query or {}
            needed = set(query)
            if sort_by:
                needed.add(sort_by)
            self._ensure_indexes(table, needed)
            candidate = self._candidate_ids(table, query)
            page_ids = self._page_ids(
                table,
                candidate,
                sort_by=sort_by,
                reverse=reverse,
                offset=offset,
                limit=limit,
            )
            return self._fetch(table, page_ids, resolve_blobs)

    def find_one(
        self,
        table: str,
        query: dict,
        *,
        sort_by: Optional[str] = None,
        reverse: bool = False,
        resolve_blobs: bool = False,
    ) -> Optional[dict]:
        records = self.find(
            table,
            query,
            sort_by=sort_by,
            reverse=reverse,
            limit=1,
            offset=0,
            resolve_blobs=resolve_blobs,
        )
        return records[0] if records else None

    def count(self, table: str, query: Optional[dict] = None) -> int:
        with self._index_lock:
            table = str(table)
            if table not in self._meta:
                return 0
            if not query:
                return self.engine.count(table)
            self._validate_find_args(table, query, None)
            self._ensure_indexes(table, set(query))
            return len(self._candidate_ids(table, query))

    def aggregate(self, table: str, column: str, op: str, query: Optional[dict] = None):
        """单列聚合：count / sum / avg / min / max。

        数值聚合使用 Decimal 参与计算，金额不会先转成 float。
        """
        table = str(table)
        op = str(op or "").lower()
        if op not in ("count", "sum", "avg", "min", "max"):
            raise ValueError(f"不支持的聚合操作：{op}")
        with self._index_lock:
            if table not in self._meta:
                raise LookupError(f"表不存在：{table}")
            if column not in self._meta[table].get("columns", []):
                raise ValueError(f"列不存在：{column}")
            query = query or {}
            self._validate_find_args(table, query, None)
            self._ensure_indexes(table, set(query) | {column})
            candidate = self._candidate_ids(table, query)
            values = [
                self._indexes[table][column].values.get(doc_id)
                for doc_id in candidate
                if doc_id in self._indexes[table][column].values
            ]
            values = [value for value in values if value is not None]
            if op == "count":
                return len(values)
            if op in ("min", "max"):
                if not values:
                    return None
                selector = min if op == "min" else max
                return selector(values, key=_sort_value)
            numeric = [
                value
                for value in values
                if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)
            ]
            if not numeric:
                return Decimal(0) if any(isinstance(v, Decimal) for v in values) else 0
            use_decimal = any(isinstance(v, Decimal) for v in numeric)
            if use_decimal:
                total = sum((Decimal(str(v)) for v in numeric), Decimal(0))
                return total if op == "sum" else total / Decimal(len(numeric))
            total = sum(numeric)
            return total if op == "sum" else total / len(numeric)

    def search_text(
        self,
        table: str,
        keyword: str,
        columns: Iterable[str] = ("title", "excerpt", "content"),
        query: Optional[dict] = None,
        *,
        sort_by: Optional[str] = None,
        reverse: bool = False,
        limit: Optional[int] = None,
        offset: int = 0,
        resolve_blobs: bool = False,
    ) -> tuple[int, list[dict]]:
        with self._index_lock:
            table = str(table)
            if table not in self._meta:
                return 0, []
            keyword = str(keyword or "").strip().lower()
            if not keyword:
                total = self.count(table, query)
                records = self.find(
                    table,
                    query,
                    sort_by=sort_by,
                    reverse=reverse,
                    limit=limit,
                    offset=offset,
                    resolve_blobs=resolve_blobs,
                )
                return total, records
            query = query or {}
            self._validate_find_args(table, query, sort_by)
            needed = set(query)
            if sort_by:
                needed.add(sort_by)
            self._ensure_indexes(table, needed)
            text_index = self._ensure_text_index(table, columns)
            candidate = {doc_id for doc_id, text in text_index.values.items() if keyword in text}
            candidate |= self._long_text.search(table, keyword)
            candidate &= set(self._all_ids.get(table, {}))
            if query:
                candidate &= self._candidate_ids(table, query)
            total = len(candidate)
            page_ids = self._page_ids(
                table,
                candidate,
                sort_by=sort_by,
                reverse=reverse,
                offset=offset,
                limit=limit,
            )
            return total, self._fetch(table, page_ids, resolve_blobs)

    def group_aggregate(
        self,
        table: str,
        group_column: str,
        value_column: str,
        op: str = "sum",
        query: Optional[dict] = None,
    ) -> dict:
        """按某列分组做 count/sum/avg/min/max。"""
        table = str(table)
        op = str(op or "").lower()
        if op not in ("count", "sum", "avg", "min", "max"):
            raise ValueError(f"不支持的聚合操作：{op}")
        with self._index_lock:
            if table not in self._meta:
                raise LookupError(f"表不存在：{table}")
            columns = self._meta[table].get("columns", [])
            if group_column not in columns or value_column not in columns:
                raise ValueError("分组列或聚合列不存在")
            query = query or {}
            self._validate_find_args(table, query, None)
            self._ensure_indexes(table, set(query) | {group_column, value_column})
            candidate = self._candidate_ids(table, query)
            group_index = self._indexes[table][group_column]
            value_index = self._indexes[table][value_column]
            groups: dict[str, tuple[Any, list]] = {}
            for doc_id in candidate:
                group = group_index.values.get(doc_id)
                value = value_index.values.get(doc_id)
                key = _unique_key(group)
                if key not in groups:
                    groups[key] = (group, [])
                groups[key][1].append(value)
            result = {}
            for key, (group, values) in groups.items():
                clean = [value for value in values if value is not None]
                if op == "count":
                    result[group] = len(clean)
                elif op in ("min", "max"):
                    selector = min if op == "min" else max
                    result[group] = selector(clean, key=_sort_value) if clean else None
                else:
                    numeric = [
                        value
                        for value in clean
                        if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)
                    ]
                    if not numeric:
                        result[group] = 0
                    elif any(isinstance(v, Decimal) for v in numeric):
                        total = sum((Decimal(str(v)) for v in numeric), Decimal(0))
                        result[group] = total if op == "sum" else total / Decimal(len(numeric))
                    else:
                        total = sum(numeric)
                        result[group] = total if op == "sum" else total / len(numeric)
            return result

    # ------------------------------------------------------------ blob

    def _blob_dir(self, table: str) -> Path:
        return self.root / BLOB_ROOT / table

    def _blob_path(self, table: str, name: str) -> Path:
        safe = Path(str(name))
        if safe.name != str(name) or safe.suffix != ".blob":
            raise ValueError(f"非法 blob 文件名：{name!r}")
        path = self._blob_dir(table) / safe.name
        try:
            path.resolve().relative_to(self._blob_dir(table).resolve())
        except ValueError as error:
            raise ValueError(f"非法 blob 路径：{name!r}") from error
        return path

    def _write_blob(self, table: str, value: str) -> str:
        directory = self._blob_dir(table)
        directory.mkdir(parents=True, exist_ok=True)
        name = f"{uuid.uuid4().hex}.blob"
        atomic_write_bytes(directory / name, value.encode("utf-8"))
        return name

    def _externalize(self, table: str, document: dict, schema: dict) -> int:
        if self.blob_threshold is None or self.blob_threshold <= 0:
            return 0
        protected = set(schema.get("unique_columns", []))
        indexes = schema.get("indexes", {})
        protected.update(indexes.get("hash", []))
        protected.update(indexes.get("order", []))
        count = 0
        for column, value in list(document.items()):
            if column == "_id" or column in protected:
                continue
            if isinstance(value, str) and len(value) > self.blob_threshold:
                document[column] = {"$blob": self._write_blob(table, value)}
                count += 1
        return count

    def _resolve_record(self, table: str, document: dict) -> None:
        for column, value in list(document.items()):
            if _is_blob_ref(value):
                path = self._blob_path(table, value["$blob"])
                try:
                    document[column] = path.read_text(encoding="utf-8")
                except FileNotFoundError as error:
                    raise FileNotFoundError(f"blob 文件缺失：{path}") from error

    def read_blob(self, table: str, record_id: str, column: str) -> Any:
        if not record_id:
            return None
        document = self.get(table, record_id)
        if document is None:
            return None
        value = document.get(column)
        if _is_blob_ref(value):
            path = self._blob_path(table, value["$blob"])
            return path.read_text(encoding="utf-8")
        return value

    def _blob_columns(self, table: str) -> list[str]:
        columns: set[str] = set()
        for _doc_id, document in self.engine.iter_documents(table, copy_result=False):
            for column, value in document.items():
                if _is_blob_ref(value):
                    columns.add(column)
        return sorted(columns)

    def blob_stats(self, table: str) -> dict:
        directory = self._blob_dir(table)
        count = 0
        size = 0
        if directory.is_dir():
            for path in directory.iterdir():
                if path.is_file():
                    count += 1
                    try:
                        size += path.stat().st_size
                    except OSError:
                        pass
        return {"count": count, "bytes": size, "path": str(directory)}

    def gc_blobs(self, table: Optional[str] = None) -> int:
        tables = [table] if table else list(self._meta)
        removed = 0
        for name in tables:
            directory = self._blob_dir(name)
            if not directory.is_dir():
                continue
            referenced: set[str] = set()
            for _doc_id, document in self.engine.iter_documents(name, copy_result=False):
                for value in document.values():
                    if _is_blob_ref(value):
                        referenced.add(value["$blob"])
            for path in directory.iterdir():
                if path.is_file() and path.name not in referenced:
                    try:
                        path.unlink()
                        removed += 1
                    except OSError:
                        pass
        return removed

    def migrate_blobs(self, table: Optional[str] = None) -> int:
        tables = [table] if table else list(self._meta)
        changed = 0
        for name in tables:
            schema = self._meta.get(name)
            if schema is None:
                continue
            for doc_id, document in list(self.engine.iter_documents(name)):
                document = copy.deepcopy(document)
                before = document.copy()
                changed += self._externalize(name, document, schema)
                if document != before:
                    self.engine.put(name, doc_id, document)
            if changed:
                self._drop_indexes(name)
                self._long_text.clear_table(name)
        return changed

    # ------------------------------------------------------------ 兼容属性

    def reload(self) -> None:
        config = {
            "cache_bytes": self.cache_bytes,
            "memtable_bytes": self.memtable_bytes,
            "sync_writes": self.sync_writes,
            "compact_segments": self.compact_segments,
        }
        self.wait_warmup(timeout=30)
        self._save_indexes()
        self._saver_stop.set()
        if self._saver_thread is not None:
            self._saver_thread.join(timeout=5)
        self.engine.close()
        self.engine = JsonEngine(self.root, **config)
        self._drop_indexes()
        self._long_text.close()
        self._long_text = _LongTextIndex(self.root)
        self._meta = self._load_meta()
        self._load_index_snapshots()
        self._saver_stop = threading.Event()
        self._start_index_saver()

    def clear_cache(self) -> None:
        self.engine.clear_cache()

    def cache_stats(self) -> dict:
        return self.engine.cache_stats()

    def flush(self, table: Optional[str] = None) -> int:
        return self.engine.flush()

    def close(self) -> None:
        self.wait_warmup(timeout=30)
        try:
            self._save_indexes()
        except Exception:
            pass
        self._saver_stop.set()
        if self._saver_thread is not None:
            self._saver_thread.join(timeout=5)
        self._long_text.close()
        self.engine.close()

    def stats(self) -> dict:
        return self.engine.stats()

    # ------------------------------------------------------------ 旧库迁移

    def _migrate_legacy(self) -> None:
        if self._meta:
            return
        legacy_tables = []
        for path in self.root.iterdir():
            if path.is_dir() and (path / "schema.json").exists():
                try:
                    legacy_tables.append(self._validate_table(path.name))
                except ValueError:
                    continue
        if not legacy_tables:
            return
        try:
            legacy = JsonDatabase(
                self.root,
                async_flush=False,
                blob_threshold=self.blob_threshold,
                auto_migrate_blobs=False,
            )
        except Exception:
            return
        try:
            schemas: dict[str, dict] = {}
            docs: dict[str, list[tuple[str, dict]]] = {}
            for table in legacy.list_tables():
                try:
                    table = self._validate_table(table)
                except ValueError:
                    continue
                info = legacy.read_table(table)
                indexes = legacy.list_indexes(table)
                schema = {
                    "table": table,
                    "columns": list(info.get("columns", [])),
                    "unique_columns": list(info.get("unique_columns", [])),
                    "indexes": {
                        "hash": list(indexes.get("hash", {}).keys()),
                        "order": list(indexes.get("order", {}).keys()),
                    },
                }
                schemas[table] = schema
                migrated: list[tuple[str, dict]] = []
                for record in legacy.find(table):
                    document = copy.deepcopy(record)
                    doc_id = str(document["_id"])
                    for column, value in list(document.items()):
                        if _is_blob_ref(value):
                            document[column] = legacy.read_blob(table, doc_id, column)
                    document["_id"] = doc_id
                    self._externalize(table, document, schema)
                    migrated.append((doc_id, document))
                docs[table] = migrated

            if not schemas:
                return
            with self.engine.transaction() as tx:
                for table, schema in schemas.items():
                    tx.put(META_COLLECTION, table, schema)
                for table, records in docs.items():
                    for doc_id, document in records:
                        tx.put(table, doc_id, document)
            self._meta = schemas
        finally:
            legacy.close()
