import os
import shutil
import tempfile
import time
import unittest

from jsonlite_engine.engine import JsonEngine
from jsonlite_engine.engine_store import JsonEngineStore


class IndexPersistenceTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jdb-index-")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def _configure(self, store):
        store.set_index_plan("items", ["category", "pinned"])
        store.set_order_plan("items", ["created"])
        store.set_text_plan("items", ["title", "excerpt", "content"])

    def test_snapshot_roundtrip_and_fts(self):
        store = JsonEngineStore(self.root, blob_threshold=20)
        try:
            self._configure(store)
            store.create_table(
                "items",
                [
                    "category",
                    "pinned",
                    "created",
                    "title",
                    "excerpt",
                    "content",
                ],
            )
            long_text = "开头" + ("中间内容" * 200) + " 末端唯一词 FTSONLY42"
            store.insert(
                "items",
                {
                    "category": "c1",
                    "pinned": False,
                    "created": "2026-01-01",
                    "title": "标题",
                    "excerpt": long_text[:140],
                    "content": long_text,
                },
            )
            store.insert(
                "items",
                {
                    "category": "c2",
                    "pinned": True,
                    "created": "2026-01-02",
                    "title": "短标题",
                    "excerpt": "短正文",
                    "content": "短正文",
                },
            )
            self.assertEqual(store.search_text("items", "FTSONLY42")[0], 1)
            self.assertEqual(store.count("items", {"category": "c1"}), 1)
            store.close()
        finally:
            try:
                store.close()
            except Exception:
                pass

        index_file = os.path.join(self.root, "indexes", "items.pkl.gz")
        self.assertTrue(os.path.exists(index_file))
        self.assertTrue(os.path.isdir(os.path.join(self.root, "indexes", "fts", "items")))

        started = time.perf_counter()
        store = JsonEngineStore(self.root, blob_threshold=20)
        try:
            self._configure(store)
            self.assertLess(time.perf_counter() - started, 2.0)
            self.assertEqual(store.count("items", {"category": "c2"}), 1)
            self.assertEqual(store.search_text("items", "FTSONLY42")[0], 1)
        finally:
            store.close()

    def test_stale_snapshot_is_warmed(self):
        store = JsonEngineStore(self.root, blob_threshold=20)
        try:
            self._configure(store)
            store.create_table(
                "items",
                ["category", "pinned", "created", "title", "excerpt", "content"],
            )
            store.insert(
                "items",
                {
                    "category": "c1",
                    "pinned": False,
                    "created": "2026-01-01",
                    "title": "旧",
                    "excerpt": "旧",
                    "content": "旧",
                },
            )
            store.close()
        finally:
            try:
                store.close()
            except Exception:
                pass

        # 绕过 store 直接写引擎，模拟索引侧车过期。
        engine = JsonEngine(self.root, sync_writes=True)
        try:
            engine.put(
                "items",
                "new",
                {
                    "_id": "new",
                    "category": "c2",
                    "pinned": True,
                    "created": "2026-01-02",
                    "title": "新",
                    "excerpt": "新",
                    "content": "新",
                },
            )
        finally:
            engine.close()

        store = JsonEngineStore(self.root, blob_threshold=20)
        try:
            self._configure(store)
            store.start_warmup(background=False)
            self.assertEqual(store.count("items", {"category": "c2"}), 1)
            self.assertEqual(store.count("items", {"pinned": True}), 1)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
