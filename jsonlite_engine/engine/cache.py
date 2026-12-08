"""有界 LRU 缓存。

只缓存解码后的文档，不缓存整张表；超过预算立即淘汰。
缓存大小按 Python 对象估算值计算，不按磁盘字节，避免低估内存。
"""

from __future__ import annotations

from collections import OrderedDict
from typing import Any, Optional


class BlockCache:
    def __init__(self, max_bytes: int) -> None:
        self.max_bytes = max(0, int(max_bytes))
        self._items: "OrderedDict[Any, tuple[Any, int]]" = OrderedDict()
        self._bytes = 0
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.rejected = 0

    @property
    def bytes(self) -> int:
        return self._bytes

    def get(self, key: Any) -> Optional[Any]:
        item = self._items.get(key)
        if item is None:
            self.misses += 1
            return None
        self._items.move_to_end(key)
        self.hits += 1
        return item[0]

    def put(self, key: Any, value: Any, size: int) -> None:
        size = max(1, int(size))
        if self.max_bytes <= 0:
            self.rejected += 1
            return
        if size > self.max_bytes:
            # 超大文档不进入缓存，避免一次读取把整个缓存挤空。
            self.rejected += 1
            return
        old = self._items.pop(key, None)
        if old is not None:
            self._bytes -= old[1]
        while self._items and self._bytes + size > self.max_bytes:
            _old_key, (_old_value, old_size) = self._items.popitem(last=False)
            self._bytes -= old_size
            self.evictions += 1
        self._items[key] = (value, size)
        self._bytes += size

    def clear(self) -> None:
        self._items.clear()
        self._bytes = 0

    def stats(self) -> dict:
        total = self.hits + self.misses
        return {
            "bytes": self._bytes,
            "max_bytes": self.max_bytes,
            "entries": len(self._items),
            "hits": self.hits,
            "misses": self.misses,
            "evictions": self.evictions,
            "rejected": self.rejected,
            "hit_rate": (self.hits / total) if total else 0.0,
        }

    def close(self) -> None:
        self.clear()
