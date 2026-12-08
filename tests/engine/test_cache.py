import shutil
import tempfile
import unittest

from jsonlite_engine.engine import JsonEngine


class CacheTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jdb-cache-")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_open_does_not_load_documents_into_cache(self):
        engine = JsonEngine(self.root, cache_bytes=4096, memtable_bytes=1 << 20)
        for index in range(30):
            engine.put("c", f"k{index}", {"value": index, "text": "x" * 100})
        engine.flush()
        engine.close()

        engine = JsonEngine(self.root, cache_bytes=4096, memtable_bytes=1 << 20)
        stats = engine.stats()
        self.assertGreaterEqual(stats["segments"], 1)
        self.assertEqual(stats["cache"]["entries"], 0)
        self.assertEqual(stats["cache"]["bytes"], 0)

        engine.get("c", "k0")
        cache = engine.cache_stats()
        self.assertEqual(cache["misses"], 1)
        self.assertGreater(cache["bytes"], 0)
        engine.get("c", "k0")
        self.assertEqual(engine.cache_stats()["hits"], 1)
        engine.close()

    def test_cache_is_bounded(self):
        engine = JsonEngine(self.root, cache_bytes=700, memtable_bytes=1 << 20)
        for index in range(20):
            engine.put("c", f"k{index}", {"value": index, "text": "x" * 200})
        engine.flush()
        engine.close()

        engine = JsonEngine(self.root, cache_bytes=700, memtable_bytes=1 << 20)
        for index in range(20):
            engine.get("c", f"k{index}")
        cache = engine.cache_stats()
        self.assertLessEqual(cache["bytes"], cache["max_bytes"])
        self.assertGreater(cache["evictions"] + cache["rejected"], 0)
        engine.close()

    def test_oversized_document_is_not_cached(self):
        engine = JsonEngine(self.root, cache_bytes=200, memtable_bytes=1 << 20)
        engine.put("c", "big", {"text": "x" * 1000})
        engine.flush()
        engine.close()

        engine = JsonEngine(self.root, cache_bytes=200, memtable_bytes=1 << 20)
        self.assertIsNotNone(engine.get("c", "big"))
        cache = engine.cache_stats()
        self.assertEqual(cache["bytes"], 0)
        self.assertGreaterEqual(cache["rejected"], 1)
        engine.close()


if __name__ == "__main__":
    unittest.main()
