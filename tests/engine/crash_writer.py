"""测试辅助：写入并提交若干事务后等待被父进程 kill。"""

import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jsonlite_engine.engine import JsonEngine  # noqa: E402


def main() -> None:
    db_dir = sys.argv[1]
    marker = Path(sys.argv[2])
    engine = JsonEngine(
        db_dir,
        cache_bytes=1024 * 1024,
        memtable_bytes=1 << 30,
        sync_writes=True,
    )
    for index in range(200):
        engine.put("crash", f"k{index}", {"index": index, "text": "x" * 64})
    marker.write_text("ready", encoding="utf-8")
    time.sleep(30)


if __name__ == "__main__":
    main()
