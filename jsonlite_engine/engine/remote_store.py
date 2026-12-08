"""JsonEngineStore 的远程适配器，让现有业务层通过 TCP 使用 Service。"""

from __future__ import annotations

import threading
from typing import Any, Optional

from .client import RemoteClient


class RemoteStore:
    def __init__(self, host: str = "127.0.0.1", port: int = 7000, timeout: float = 30.0) -> None:
        self.host = host
        self.port = int(port)
        self.timeout = timeout
        self._local = threading.local()
        self._clients: list[RemoteClient] = []
        self._lock = threading.Lock()
        self.root = f"{host}:{port}"

    @property
    def client(self) -> RemoteClient:
        client = getattr(self._local, "client", None)
        if client is None:
            client = RemoteClient(self.host, self.port, timeout=self.timeout)
            self._local.client = client
            with self._lock:
                self._clients.append(client)
        return client

    def list_tables(self) -> list[str]:
        return self.client.call("tables")

    def read_table(self, table: str) -> dict:
        return self.client.call("read_table", table=table)

    def column_names(self, table: str) -> list[str]:
        return self.client.call("column_names", table=table)

    def list_indexes(self, table: str) -> dict:
        return self.client.call("list_indexes", table=table)

    def create_table(self, table: str, columns, unique_columns=()) -> dict:
        return self.client.call(
            "create_table",
            table=table,
            columns=list(columns),
            unique_columns=list(unique_columns),
        )

    def add_column(self, table: str, column: str) -> dict:
        return self.client.call("add_column", table=table, column=column)

    def create_index(self, table: str, column: str, order: bool = True) -> dict:
        return self.client.call("create_index", table=table, column=column, order=order)

    def set_unique_columns(self, table: str, columns) -> dict:
        return self.client.call("set_unique_columns", table=table, unique_columns=list(columns))

    def drop_table(self, table: str) -> bool:
        return bool(self.client.call("drop_table", table=table))

    def insert(self, table: str, document: dict) -> dict:
        doc_id = document.get("_id")
        return self.client.call("put", table=table, doc_id=doc_id, document=document)

    def get(self, table: str, record_id: str, resolve_blobs: bool = False) -> Optional[dict]:
        return self.client.call(
            "get",
            table=table,
            doc_id=str(record_id),
            resolve_blobs=resolve_blobs,
        )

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
        return self.client.call(
            "find",
            table=table,
            query=query,
            sort_by=sort_by,
            reverse=reverse,
            limit=limit,
            offset=offset,
            resolve_blobs=resolve_blobs,
        )

    def find_one(
        self,
        table: str,
        query: dict,
        *,
        sort_by: Optional[str] = None,
        reverse: bool = False,
        resolve_blobs: bool = False,
    ) -> Optional[dict]:
        return self.client.call(
            "find_one",
            table=table,
            query=query,
            sort_by=sort_by,
            reverse=reverse,
            resolve_blobs=resolve_blobs,
        )

    def count(self, table: str, query: Optional[dict] = None) -> int:
        return int(self.client.call("count", table=table, query=query))

    def update(self, table: str, record_id: str, changes: dict) -> Optional[dict]:
        return self.client.call("update", table=table, doc_id=str(record_id), document=changes)

    def delete(self, table: str, record_id: str) -> bool:
        return bool(self.client.call("delete", table=table, doc_id=str(record_id)))

    def delete_many(self, table: str, query: dict) -> int:
        return int(self.client.call("delete_many", table=table, query=query or {}))

    def read_blob(self, table: str, record_id: str, column: str) -> Any:
        return self.client.call("read_blob", table=table, doc_id=str(record_id), column=column)

    def gc_blobs(self, table: Optional[str] = None) -> int:
        return int(self.client.call("gc_blobs", table=table))

    def migrate_blobs(self, table: Optional[str] = None) -> int:
        return int(self.client.call("migrate_blobs", table=table))

    def set_index_plan(self, table: str, columns) -> None:
        self.client.call("set_index_plan", table=table, columns=list(columns))

    def set_order_plan(self, table: str, columns) -> None:
        self.client.call("set_order_plan", table=table, columns=list(columns))

    def set_text_plan(self, table: str, columns) -> None:
        self.client.call("set_text_plan", table=table, columns=list(columns))

    def start_warmup(self, background: bool = True) -> None:
        self.client.call("start_warmup", background=background)

    def flush(self, table: Optional[str] = None) -> int:
        return int(self.client.call("flush") or 0)

    def reload(self) -> None:
        self.client.call("reload")

    def stats(self) -> dict:
        return self.client.call("stats")

    def close(self) -> None:
        with self._lock:
            clients = list(self._clients)
            self._clients.clear()
        for client in clients:
            client.close()
        self._local = threading.local()
