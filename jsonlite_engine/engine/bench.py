"""v0.1 引擎的轻量基准测试。

运行：
    python -m jsonlite_engine.engine.bench
    python -m jsonlite_engine.engine.bench --count 50000
"""

from __future__ import annotations

import argparse
import os
import shutil
import tempfile
import time

from .engine import JsonEngine


def human_size(size: int) -> str:
    value = float(size)
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            return f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} GB"


def directory_stats(root: str) -> tuple[int, int]:
    files = 0
    size = 0
    for base, _dirs, names in os.walk(root):
        for name in names:
            files += 1
            try:
                size += os.path.getsize(os.path.join(base, name))
            except OSError:
                pass
    return files, size


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=10_000)
    parser.add_argument("--sync", action="store_true", help="每次提交 fsync（更慢、更耐久）")
    parser.add_argument("--keep", action="store_true", help="保留测试数据库目录")
    args = parser.parse_args()

    root = tempfile.mkdtemp(prefix="jsonlite-engine-bench-")
    try:
        start = time.perf_counter()
        engine = JsonEngine(
            root,
            cache_bytes=8 * 1024 * 1024,
            memtable_bytes=8 * 1024 * 1024,
            sync_writes=args.sync,
            compact_segments=8,
        )
        for index in range(args.count):
            engine.put(
                "products",
                f"p{index}",
                {
                    "name": f"商品 {index}",
                    "price": index % 10_000,
                    "stock": index % 100,
                    "tags": ["a", "b", "c"],
                    "description": "描述" * 100,
                },
            )
        engine.flush()
        engine.close()
        write_time = time.perf_counter() - start
        files, size = directory_stats(root)
        print(f"write {args.count}: {write_time:.2f}s, files={files}, disk={human_size(size)}")

        start = time.perf_counter()
        engine = JsonEngine(
            root,
            cache_bytes=8 * 1024 * 1024,
            memtable_bytes=8 * 1024 * 1024,
            sync_writes=args.sync,
            compact_segments=8,
        )
        reopen_time = time.perf_counter() - start
        stats = engine.stats()
        print(
            f"open: {reopen_time:.3f}s, segments={stats['segments']}, "
            f"documents={stats['documents']}, cache_entries={stats['cache']['entries']}"
        )

        start = time.perf_counter()
        for index in range(0, args.count, max(1, args.count // 100)):
            engine.get("products", f"p{index}")
        get_time = time.perf_counter() - start
        print(f"get 100: {get_time * 1000:.1f}ms, cache_bytes={engine.cache_stats()['bytes']}")

        start = time.perf_counter()
        page = engine.scan("products", limit=50, offset=min(args.count // 2, 5000))
        scan_time = time.perf_counter() - start
        print(f"scan 50: {scan_time * 1000:.1f}ms, got={len(page)}")
        engine.close()
    finally:
        if args.keep:
            print(f"kept: {root}")
        else:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
