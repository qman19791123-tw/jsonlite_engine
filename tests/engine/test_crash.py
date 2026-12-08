import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from jsonlite_engine.engine import JsonEngine

HERE = Path(__file__).resolve().parent
WRITER = HERE / "crash_writer.py"


class CrashTests(unittest.TestCase):
    def test_kill_after_commits_recovers_all(self):
        root = tempfile.mkdtemp(prefix="jdb-crash-")
        marker = Path(root) / "ready.marker"
        process = subprocess.Popen(
            [sys.executable, "-u", str(WRITER), root, str(marker)],
            cwd=str(HERE.parents[1]),
        )
        try:
            deadline = time.time() + 20
            while time.time() < deadline:
                if marker.exists():
                    break
                if process.poll() is not None:
                    raise AssertionError(f"crash writer exited early: {process.returncode}")
                time.sleep(0.05)
            else:
                raise AssertionError("crash writer did not become ready")
            process.kill()
            process.wait(timeout=10)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)

        try:
            engine = JsonEngine(root, memtable_bytes=1 << 20, sync_writes=True)
            try:
                self.assertEqual(engine.count("crash"), 200)
                self.assertEqual(engine.get("crash", "k0")["index"], 0)
                self.assertEqual(engine.get("crash", "k199")["index"], 199)
            finally:
                engine.close()
        finally:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
