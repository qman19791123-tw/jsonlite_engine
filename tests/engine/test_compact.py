import os
import shutil
import tempfile
import unittest

from jsonlite_engine.engine import JsonEngine


class CompactTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jdb-compact-")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_compact_removes_old_versions_and_tombstones(self):
        engine = JsonEngine(
            self.root,
            cache_bytes=4096,
            memtable_bytes=1000,
            sync_writes=False,
            compact_segments=3,
        )
        try:
            for index in range(40):
                engine.put("c", f"k{index}", {"v": index, "text": "x" * 40})
            for index in range(0, 40, 2):
                engine.put("c", f"k{index}", {"v": index + 1000})
            for index in range(0, 10):
                engine.delete("c", f"k{index}")
            engine.flush()
            engine.compact()
            self.assertEqual(engine.count("c"), 30)
            self.assertEqual(engine.stats()["segments"], 1)
            self.assertIsNone(engine.get("c", "k0"))
            self.assertEqual(engine.get("c", "k10")["v"], 1010)
            self.assertEqual(engine.get("c", "k12")["v"], 1012)
            segment_dir = os.path.join(self.root, "segments")
            self.assertEqual(len(os.listdir(segment_dir)), 1)
        finally:
            engine.close()

        engine = JsonEngine(
            self.root,
            cache_bytes=4096,
            memtable_bytes=1000,
            sync_writes=False,
            compact_segments=3,
        )
        try:
            self.assertEqual(engine.count("c"), 30)
            self.assertIsNone(engine.get("c", "k0"))
            self.assertEqual(engine.get("c", "k12")["v"], 1012)
        finally:
            engine.close()


if __name__ == "__main__":
    unittest.main()
