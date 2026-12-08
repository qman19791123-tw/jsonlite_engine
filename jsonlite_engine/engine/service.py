"""JSONLite TCP 服务端：单写队列 + 读线程 + 背压 + 令牌桶限流。

协议是 JSON Lines：
请求  {"id": 1, "op": "get", "table": "posts", "doc_id": "p1"}
响应  {"id": 1, "ok": true, "data": {...}}
错误  {"id": 1, "ok": false, "error": {"code": "...", "message": "..."}}
"""

from __future__ import annotations

import json
import queue
import socketserver
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

from ..engine_store import JsonEngineStore
from .errors import (
    DeadlockError,
    EngineLockedError,
    TransactionConflictError,
    TransactionError,
    ValidationError,
)


class ServiceBusy(TransactionError):
    pass


class ServiceStopped(TransactionError):
    pass


class RateLimited(TransactionError):
    pass


class _TokenBucket:
    def __init__(self, rate: float, capacity: int) -> None:
        self.rate = max(0.1, float(rate))
        self.capacity = max(1, int(capacity))
        self.tokens = float(capacity)
        self.updated = time.monotonic()
        self.lock = threading.Lock()

    def allow(self) -> bool:
        with self.lock:
            now = time.monotonic()
            self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
            self.updated = now
            if self.tokens < 1.0:
                return False
            self.tokens -= 1.0
            return True


class _RateLimiter:
    def __init__(self, rate: float, capacity: int) -> None:
        self.rate = rate
        self.capacity = capacity
        self.buckets: dict[str, _TokenBucket] = {}
        self.lock = threading.Lock()

    def allow(self, ip: str) -> bool:
        with self.lock:
            bucket = self.buckets.get(ip)
            if bucket is None:
                bucket = _TokenBucket(self.rate, self.capacity)
                self.buckets[ip] = bucket
            return bucket.allow()


@dataclass
class _WriteJob:
    operation: Callable[[], Any]
    done: threading.Event
    result: Any = None
    error: Optional[BaseException] = None


class EngineService:
    def __init__(
        self,
        root: str | Path,
        *,
        host: str = "127.0.0.1",
        port: int = 7000,
        read_workers: int = 8,
        write_queue_size: int = 256,
        rate_per_second: float = 2000.0,
        rate_burst: int = 4000,
        store: Optional[JsonEngineStore] = None,
    ) -> None:
        self.host = host
        self.port = int(port)
        self.read_workers = max(1, int(read_workers))
        self.store = store or JsonEngineStore(root, sync_writes=True)
        self._read_slots = threading.BoundedSemaphore(self.read_workers)
        self._write_queue: queue.Queue[_WriteJob] = queue.Queue(maxsize=max(1, int(write_queue_size)))
        self._rate = _RateLimiter(rate_per_second, rate_burst)
        self._stopping = threading.Event()
        self._writer = threading.Thread(target=self._writer_loop, name="jdb-writer", daemon=True)
        self._writer.start()
        self._server: Optional[socketserver.ThreadingTCPServer] = None

    # ------------------------------------------------------------ 队列

    def _writer_loop(self) -> None:
        while True:
            job = self._write_queue.get()
            if job is None:
                self._write_queue.task_done()
                return
            try:
                job.result = job.operation()
            except BaseException as error:
                job.error = error
            finally:
                job.done.set()
                self._write_queue.task_done()

    def _submit_write(self, operation: Callable[[], Any]) -> Any:
        if self._stopping.is_set():
            raise ServiceStopped("服务正在关闭")
        job = _WriteJob(operation, threading.Event())
        try:
            self._write_queue.put_nowait(job)
        except queue.Full as error:
            raise ServiceBusy("写队列已满，请重试") from error
        if not job.done.wait(timeout=30):
            raise ServiceBusy("写请求排队超时")
        if job.error is not None:
            raise job.error
        return job.result

    # ------------------------------------------------------------ 协议

    def dispatch(self, request: dict, peer: str = "") -> dict:
        request_id = request.get("id")
        try:
            if not self._rate.allow(peer or "local"):
                raise RateLimited("请求过于频繁")
            op = str(request.get("op", "")).lower()
            if op in (
                "ping",
                "stats",
                "tables",
                "get",
                "find",
                "find_one",
                "count",
                "aggregate",
                "group_aggregate",
                "read_table",
                "list_indexes",
                "column_names",
                "read_blob",
            ):
                with self._read_slots:
                    data = self._read_op(op, request)
            elif op in (
                "put",
                "insert",
                "update",
                "delete",
                "delete_many",
                "create_table",
                "add_column",
                "create_index",
                "set_unique_columns",
                "drop_table",
                "gc_blobs",
                "migrate_blobs",
                "flush",
                "reload",
                "start_warmup",
                "set_index_plan",
                "set_order_plan",
                "set_text_plan",
            ):
                data = self._submit_write(lambda: self._write_op(op, request))
            else:
                raise ValidationError(f"未知操作：{op}")
            return {"id": request_id, "ok": True, "data": data}
        except EngineLockedError as error:
            return self._error(request_id, "locked", str(error))
        except RateLimited as error:
            return self._error(request_id, "rate_limited", str(error), 1000)
        except ServiceBusy as error:
            return self._error(request_id, "busy", str(error), 250)
        except TransactionConflictError as error:
            return self._error(request_id, "conflict", str(error))
        except DeadlockError as error:
            return self._error(request_id, "deadlock", str(error))
        except (ValidationError, ValueError, KeyError, TypeError) as error:
            return self._error(request_id, "invalid", str(error))
        except Exception as error:
            return self._error(request_id, "internal", str(error))

    @staticmethod
    def _error(request_id, code: str, message: str, retry_after_ms: Optional[int] = None) -> dict:
        error = {"code": code, "message": message}
        if retry_after_ms is not None:
            error["retry_after_ms"] = retry_after_ms
        return {"id": request_id, "ok": False, "error": error}

    def _read_op(self, op: str, req: dict) -> Any:
        if op == "ping":
            return {"pong": True, "time": time.time()}
        if op == "stats":
            return self.store.stats()
        if op == "tables":
            return self.store.list_tables()
        table = str(req.get("table", ""))
        if op == "get":
            return self.store.get(
                table,
                str(req.get("doc_id", "")),
                resolve_blobs=bool(req.get("resolve_blobs")),
            )
        if op == "find":
            return self.store.find(
                table,
                req.get("query"),
                sort_by=req.get("sort_by"),
                reverse=bool(req.get("reverse")),
                limit=req.get("limit", 100),
                offset=int(req.get("offset", 0)),
                resolve_blobs=bool(req.get("resolve_blobs")),
            )
        if op == "find_one":
            return self.store.find_one(
                table,
                req.get("query") or {},
                sort_by=req.get("sort_by"),
                reverse=bool(req.get("reverse")),
                resolve_blobs=bool(req.get("resolve_blobs")),
            )
        if op == "read_table":
            return self.store.read_table(table)
        if op == "list_indexes":
            return self.store.list_indexes(table)
        if op == "column_names":
            return self.store.column_names(table)
        if op == "read_blob":
            return self.store.read_blob(table, str(req.get("doc_id", "")), str(req.get("column", "")))
        if op == "count":
            return self.store.count(table, req.get("query"))
        if op == "aggregate":
            return self.store.aggregate(
                table,
                str(req.get("column", "")),
                str(req.get("agg", "sum")),
                req.get("query"),
            )
        if op == "group_aggregate":
            return self.store.group_aggregate(
                table,
                str(req.get("group_column", "")),
                str(req.get("value_column", "")),
                str(req.get("agg", "sum")),
                req.get("query"),
            )
        raise ValidationError(f"未知操作：{op}")

    def _write_op(self, op: str, req: dict) -> Any:
        table = str(req.get("table", ""))
        if op in ("put", "insert"):
            document = req.get("document")
            if not isinstance(document, dict):
                raise ValidationError("document 必须是 JSON 对象")
            doc_id = str(req.get("doc_id") or "")
            if doc_id:
                document = {**document, "_id": doc_id}
            return self.store.insert(table, document)
        if op == "delete_many":
            return self.store.delete_many(table, req.get("query") or {})
        if op == "add_column":
            return self.store.add_column(table, str(req.get("column", "")))
        if op == "create_index":
            return self.store.create_index(table, str(req.get("column", "")), bool(req.get("order", True)))
        if op == "set_unique_columns":
            return self.store.set_unique_columns(table, req.get("unique_columns", []))
        if op == "gc_blobs":
            return self.store.gc_blobs(req.get("table"))
        if op == "migrate_blobs":
            return self.store.migrate_blobs(req.get("table"))
        if op == "flush":
            return self.store.flush()
        if op == "reload":
            return self.store.reload() or True
        if op == "start_warmup":
            self.store.start_warmup(background=bool(req.get("background", True)))
            return True
        if op in ("set_index_plan", "set_order_plan", "set_text_plan"):
            columns = req.get("columns", [])
            if op == "set_index_plan":
                self.store.set_index_plan(table, columns)
            elif op == "set_order_plan":
                self.store.set_order_plan(table, columns)
            else:
                self.store.set_text_plan(table, columns)
            return True
        if op == "update":
            document = req.get("document")
            if not isinstance(document, dict):
                raise ValidationError("document 必须是 JSON 对象")
            return self.store.update(table, str(req.get("doc_id", "")), document)
        if op == "delete":
            return self.store.delete(table, str(req.get("doc_id", "")))
        if op == "create_table":
            return self.store.create_table(table, req.get("columns", []), req.get("unique_columns", []))
        if op == "drop_table":
            return self.store.drop_table(table)
        raise ValidationError(f"未知写操作：{op}")

    # ------------------------------------------------------------ 网络

    def serve_forever(self) -> None:
        service = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self) -> None:
                peer = self.client_address[0]
                for line in self.rfile:
                    if not line.strip():
                        continue
                    try:
                        request = json.loads(line.decode("utf-8"))
                        if not isinstance(request, dict):
                            raise ValueError("请求必须是 JSON 对象")
                    except Exception as error:
                        response = service._error(None, "invalid", str(error))
                    else:
                        response = service.dispatch(request, peer)
                    self.wfile.write(
                        (json.dumps(response, ensure_ascii=False, default=str) + "\n").encode("utf-8")
                    )
                    self.wfile.flush()

        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True
            request_queue_size = 128

        self._server = Server((self.host, self.port), Handler)
        try:
            self._server.serve_forever(poll_interval=0.2)
        finally:
            self.close()

    def stop(self) -> None:
        self._stopping.set()
        server = self._server
        if server is not None:
            try:
                server.shutdown()
            except Exception:
                pass

    def close(self) -> None:
        self._stopping.set()
        server = self._server
        if server is not None:
            try:
                server.server_close()
            except Exception:
                pass
        try:
            self._write_queue.put_nowait(None)
        except queue.Full:
            pass
        self._writer.join(timeout=10)
        try:
            self.store.close()
        except Exception:
            pass
