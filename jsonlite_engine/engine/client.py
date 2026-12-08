"""CLI / 服务端共用客户端：LocalClient（直接打开）和 RemoteClient（TCP）。"""

from __future__ import annotations

import json
import socket
import threading
from pathlib import Path
from typing import Any

from ..engine_store import JsonEngineStore


class ClientError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class LocalClient:
    def __init__(self, root: str | Path, **kwargs) -> None:
        self.store = JsonEngineStore(root, **kwargs)

    def call(self, op: str, **kwargs) -> Any:
        if op == "ping":
            return {"pong": True}
        if op == "tables":
            return self.store.list_tables()
        if op == "stats":
            return self.store.stats()
        if op == "get":
            return self.store.get(
                kwargs["table"],
                kwargs.get("doc_id", ""),
                resolve_blobs=bool(kwargs.get("resolve_blobs")),
            )
        if op == "find":
            return self.store.find(
                kwargs["table"],
                kwargs.get("query"),
                sort_by=kwargs.get("sort_by"),
                reverse=bool(kwargs.get("reverse")),
                limit=kwargs.get("limit", 100),
                offset=int(kwargs.get("offset", 0)),
                resolve_blobs=bool(kwargs.get("resolve_blobs")),
            )
        if op == "count":
            return self.store.count(kwargs["table"], kwargs.get("query"))
        if op == "aggregate":
            return self.store.aggregate(
                kwargs["table"],
                kwargs["column"],
                kwargs.get("agg", "sum"),
                kwargs.get("query"),
            )
        if op == "group_aggregate":
            return self.store.group_aggregate(
                kwargs["table"],
                kwargs["group_column"],
                kwargs["value_column"],
                kwargs.get("agg", "sum"),
                kwargs.get("query"),
            )
        if op == "put":
            document = dict(kwargs["document"])
            if kwargs.get("doc_id"):
                document["_id"] = str(kwargs["doc_id"])
            return self.store.insert(kwargs["table"], document)
        if op == "update":
            return self.store.update(kwargs["table"], kwargs["doc_id"], kwargs["document"])
        if op == "delete":
            return self.store.delete(kwargs["table"], kwargs["doc_id"])
        if op == "create_table":
            return self.store.create_table(
                kwargs["table"],
                kwargs.get("columns", []),
                kwargs.get("unique_columns", []),
            )
        if op == "drop_table":
            return self.store.drop_table(kwargs["table"])
        raise ClientError("invalid", f"未知操作：{op}")

    def close(self) -> None:
        self.store.close()


class RemoteClient:
    def __init__(self, host: str = "127.0.0.1", port: int = 7000, timeout: float = 30.0) -> None:
        self.socket = socket.create_connection((host, int(port)), timeout=timeout)
        self.reader = self.socket.makefile("rb")
        self.writer = self.socket.makefile("wb")
        self.counter = 0
        self._lock = threading.RLock()

    def call(self, op: str, **kwargs) -> Any:
        with self._lock:
            self.counter += 1
            request_id = self.counter
            request = {"id": request_id, "op": op}
            request.update(kwargs)
            self.writer.write((json.dumps(request, ensure_ascii=False, default=str) + "\n").encode("utf-8"))
            self.writer.flush()
            line = self.reader.readline()
            if not line:
                raise ClientError("closed", "服务端关闭了连接")
            response = json.loads(line.decode("utf-8"))
            if response.get("id") != request_id:
                raise ClientError(
                    "protocol",
                    f"响应 ID 不匹配：期望 {request_id}，收到 {response.get('id')}",
                )
            if not response.get("ok"):
                error = response.get("error", {})
                raise ClientError(error.get("code", "error"), error.get("message", "请求失败"))
            return response.get("data")

    def close(self) -> None:
        with self._lock:
            try:
                self.writer.close()
                self.reader.close()
                self.socket.close()
            except OSError:
                pass
