"""JSONLite CLI：维护、数据操作、本地/远程模式和 Service 启动。"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path
from typing import Any

from .client import ClientError, LocalClient, RemoteClient
from .expression import evaluate
from .files import ProcessLock
from .maintenance import fsck, repair
from .service import EngineService


def _parse_remote(value: str | None):
    if not value:
        return None
    if ":" not in value:
        raise ValueError("--remote 必须是 host:port")
    host, port = value.rsplit(":", 1)
    return host, int(port)


def _client(args) -> LocalClient | RemoteClient:
    remote = _parse_remote(getattr(args, "remote", None))
    if remote:
        return RemoteClient(*remote)
    return LocalClient(getattr(args, "root", ".") or ".")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2, default=str)


def _read_document(path: str) -> dict:
    if path in ("-", "/dev/stdin"):
        raw = sys.stdin.read()
    else:
        raw = Path(path).read_text(encoding="utf-8")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("文档必须是 JSON 对象")
    return value


def _print(data: Any, as_json: bool) -> None:
    if as_json or not isinstance(data, (str, bytes)):
        print(_json(data))
    else:
        print(data)


def _add_common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--root", default=".", help="本地数据库目录")
    parser.add_argument("--remote", help="远程服务 host:port")
    parser.add_argument("--json", action="store_true", dest="as_json")


def _add_read_commands(sub) -> None:
    for name in ("tables", "stats"):
        cmd = sub.add_parser(name)
        _add_common(cmd)
    cmd = sub.add_parser("get")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("doc_id")
    cmd.add_argument("--resolve-blobs", action="store_true")
    cmd = sub.add_parser("find")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("--query", default="")
    cmd.add_argument("--sort-by")
    cmd.add_argument("--reverse", action="store_true")
    cmd.add_argument("--limit", type=int, default=100)
    cmd.add_argument("--offset", type=int, default=0)
    cmd.add_argument("--resolve-blobs", action="store_true")
    cmd = sub.add_parser("count")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("--query", default="")
    cmd = sub.add_parser("aggregate")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("column")
    cmd.add_argument("--agg", default="sum")
    cmd.add_argument("--query", default="")
    cmd = sub.add_parser("group")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("group_column")
    cmd.add_argument("value_column")
    cmd.add_argument("--agg", default="sum")
    cmd.add_argument("--query", default="")
    cmd = sub.add_parser("expr")
    cmd.add_argument("expression")
    cmd.add_argument("--file", required=True)
    cmd.add_argument("--json", action="store_true", dest="as_json")


def _add_write_commands(sub) -> None:
    cmd = sub.add_parser("put")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("doc_id", nargs="?")
    cmd.add_argument("--file", default="-")
    cmd = sub.add_parser("update")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("doc_id")
    cmd.add_argument("--file", default="-")
    cmd = sub.add_parser("delete")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("doc_id")
    cmd = sub.add_parser("create-table")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("--columns", required=True)
    cmd.add_argument("--unique-columns", default="")
    cmd = sub.add_parser("drop-table")
    _add_common(cmd)
    cmd.add_argument("table")


def _add_data_commands(sub) -> None:
    cmd = sub.add_parser("export")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("--file", required=True)
    cmd.add_argument("--query", default="")
    cmd.add_argument("--resolve-blobs", action="store_true")
    cmd = sub.add_parser("import")
    _add_common(cmd)
    cmd.add_argument("table")
    cmd.add_argument("--file", required=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="jdb")
    sub = parser.add_subparsers(dest="command", required=True)

    for name in ("fsck", "repair"):
        cmd = sub.add_parser(name)
        cmd.add_argument("root", type=Path)
        cmd.add_argument("--json", action="store_true", dest="as_json")

    serve = sub.add_parser("serve")
    serve.add_argument("root", type=Path)
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=7000)
    serve.add_argument("--read-workers", type=int, default=8)
    serve.add_argument("--write-queue", type=int, default=256)
    serve.add_argument("--rate", type=float, default=2000.0)
    serve.add_argument("--burst", type=int, default=4000)

    backup = sub.add_parser("backup")
    backup.add_argument("root", type=Path)
    backup.add_argument("--to", required=True, type=Path)

    restore = sub.add_parser("restore")
    restore.add_argument("source", type=Path)
    restore.add_argument("--to", required=True, type=Path)

    _add_read_commands(sub)
    _add_write_commands(sub)
    _add_data_commands(sub)

    args = parser.parse_args(argv)
    try:
        if args.command == "fsck":
            data = fsck(args.root)
            _print(data, args.as_json)
            return 0 if data.get("ok") else 1
        if args.command == "repair":
            data = repair(args.root)
            _print(data, args.as_json)
            return 0
        if args.command == "serve":
            service = EngineService(
                args.root,
                host=args.host,
                port=args.port,
                read_workers=args.read_workers,
                write_queue_size=args.write_queue,
                rate_per_second=args.rate,
                rate_burst=args.burst,
            )
            print(f"jdbd listening on {args.host}:{args.port}")
            try:
                service.serve_forever()
            except KeyboardInterrupt:
                service.close()
            return 0
        if args.command == "backup":
            lock = ProcessLock(args.root / ".lock")
            lock.acquire()
            try:
                if args.to.exists():
                    raise ValueError(f"备份目标已存在：{args.to}")
                shutil.copytree(
                    args.root,
                    args.to,
                    ignore=shutil.ignore_patterns(".lock", "*.tmp"),
                )
            finally:
                lock.release()
            print(f"backup -> {args.to}")
            return 0
        if args.command == "restore":
            if args.to.exists() and any(args.to.iterdir()):
                raise ValueError(f"恢复目标非空：{args.to}")
            shutil.copytree(args.source, args.to, dirs_exist_ok=True)
            print(f"restore -> {args.to}")
            return 0
        if args.command == "expr":
            print(_json(evaluate(args.expression, _read_document(args.file))))
            return 0
        if args.command == "import":
            client = _client(args)
            try:
                data = json.loads(Path(args.file).read_text(encoding="utf-8"))
                if not isinstance(data, list):
                    raise ValueError("导入文件必须是记录数组")
                for document in data:
                    if not isinstance(document, dict):
                        raise ValueError("导入记录必须是对象")
                    client.call("put", table=args.table, document=document)
                print(f"imported {len(data)}")
            finally:
                client.close()
            return 0

        client = _client(args)
        try:
            query = json.loads(args.query) if getattr(args, "query", "") else None
            if args.command == "tables":
                data = client.call("tables")
            elif args.command == "stats":
                data = client.call("stats")
            elif args.command == "get":
                data = client.call(
                    "get",
                    table=args.table,
                    doc_id=args.doc_id,
                    resolve_blobs=args.resolve_blobs,
                )
            elif args.command == "find":
                data = client.call(
                    "find",
                    table=args.table,
                    query=query,
                    sort_by=args.sort_by,
                    reverse=args.reverse,
                    limit=args.limit,
                    offset=args.offset,
                    resolve_blobs=args.resolve_blobs,
                )
            elif args.command == "count":
                data = client.call("count", table=args.table, query=query)
            elif args.command == "aggregate":
                data = client.call(
                    "aggregate",
                    table=args.table,
                    column=args.column,
                    agg=args.agg,
                    query=query,
                )
            elif args.command == "group":
                data = client.call(
                    "group_aggregate",
                    table=args.table,
                    group_column=args.group_column,
                    value_column=args.value_column,
                    agg=args.agg,
                    query=query,
                )
            elif args.command == "put":
                data = client.call(
                    "put",
                    table=args.table,
                    doc_id=args.doc_id,
                    document=_read_document(args.file),
                )
            elif args.command == "update":
                data = client.call(
                    "update",
                    table=args.table,
                    doc_id=args.doc_id,
                    document=_read_document(args.file),
                )
            elif args.command == "delete":
                data = client.call("delete", table=args.table, doc_id=args.doc_id)
            elif args.command == "create-table":
                columns = [c for c in args.columns.split(",") if c.strip()]
                unique = [c for c in args.unique_columns.split(",") if c.strip()]
                data = client.call(
                    "create_table",
                    table=args.table,
                    columns=columns,
                    unique_columns=unique,
                )
            elif args.command == "drop-table":
                data = client.call("drop_table", table=args.table)
            elif args.command == "export":
                data = client.call(
                    "find",
                    table=args.table,
                    query=query,
                    limit=None,
                    offset=0,
                    resolve_blobs=args.resolve_blobs,
                )
                Path(args.file).write_text(_json(data) + "\n", encoding="utf-8")
                print(f"exported {len(data)} -> {args.file}")
                return 0
            else:
                raise ValueError(f"未知命令：{args.command}")
            _print(data, getattr(args, "as_json", False))
            return 0
        finally:
            client.close()
    except ClientError as error:
        print(f"error[{error.code}]: {error}", file=sys.stderr)
        return 2
    except Exception as error:
        print(f"error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
