import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path

from jsonlite_engine.engine import EngineLockedError, JsonEngine
from jsonlite_engine.engine.cli import main as cli_main
from jsonlite_engine.engine.maintenance import fsck, repair


class MaintenanceTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jdb-maint-")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_process_lock(self):
        engine = JsonEngine(self.root, sync_writes=True)
        try:
            with self.assertRaises(EngineLockedError):
                JsonEngine(self.root, sync_writes=True)
        finally:
            engine.close()
        engine = JsonEngine(self.root, sync_writes=True)
        engine.close()

    def test_fsck_repair_missing_segment(self):
        engine = JsonEngine(self.root, sync_writes=True)
        engine.put("c", "a", {"v": 1})
        engine.flush()
        engine.put("c", "b", {"v": 2})
        engine.flush()
        engine.close()

        manifest_path = os.path.join(self.root, "manifest.json")
        manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
        segments = manifest["segments"]
        self.assertGreaterEqual(len(segments), 2)
        newest = os.path.join(self.root, segments[-1])
        os.remove(newest)

        result = fsck(self.root)
        self.assertFalse(result["ok"])
        self.assertTrue(any("segment 缺失" in item for item in result["issues"]))

        repaired = repair(self.root)
        self.assertTrue(repaired["ok"])
        self.assertTrue(repaired["actions"])
        after = fsck(self.root)
        self.assertTrue(after["ok"])

        engine = JsonEngine(self.root, sync_writes=True)
        try:
            # 旧 segment 中的数据仍可读；缺失段里的数据无法恢复。
            self.assertEqual(engine.get("c", "a")["v"], 1)
        finally:
            engine.close()

    def test_cli(self):
        engine = JsonEngine(self.root, sync_writes=True)
        engine.put("c", "a", {"v": 1})
        engine.close()
        self.assertEqual(cli_main(["fsck", self.root, "--json"]), 0)


if __name__ == "__main__":
    unittest.main()
