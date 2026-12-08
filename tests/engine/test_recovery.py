import os
import shutil
import struct
import tempfile
import unittest
import zlib

from jsonlite_engine.engine import JsonEngine, jsonb, wal


def append_raw_put(path, txid, collection, doc_id, document):
    payload = bytearray()
    payload += struct.pack("<Q", txid)
    payload.append(wal.OP_PUT)
    coll = collection.encode("utf-8")
    ident = doc_id.encode("utf-8")
    data = jsonb.dumps(document)
    payload += struct.pack("<I", len(coll)) + coll
    payload += struct.pack("<I", len(ident)) + ident
    payload += struct.pack("<I", len(data)) + data
    raw = bytes(payload)
    frame = struct.pack("<II", len(raw), zlib.crc32(raw) & 0xFFFFFFFF) + raw
    with open(path, "ab") as handle:
        handle.write(frame)
        handle.flush()
        os.fsync(handle.fileno())


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jdb-recovery-")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_wal_replay_without_flush(self):
        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        engine.put("c", "a", {"v": 1})
        engine.put("c", "b", {"v": 2})
        wal_rel = engine.stats()["wal_file"]
        engine.close(flush=False)

        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        self.assertEqual(engine.get("c", "a")["v"], 1)
        self.assertEqual(engine.get("c", "b")["v"], 2)
        self.assertTrue(os.path.exists(os.path.join(self.root, wal_rel)))
        engine.close()

    def test_truncated_tail_is_ignored(self):
        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        engine.put("c", "a", {"v": 1})
        engine.put("c", "b", {"v": 2})
        wal_rel = engine.stats()["wal_file"]
        engine.close(flush=False)

        path = os.path.join(self.root, wal_rel)
        size = os.path.getsize(path)
        with open(path, "r+b") as handle:
            handle.truncate(size - 5)

        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        self.assertEqual(engine.get("c", "a")["v"], 1)
        self.assertIsNone(engine.get("c", "b"))
        # 截断后仍应能继续追加并恢复。
        engine.put("c", "c", {"v": 3})
        engine.close()
        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        self.assertEqual(engine.get("c", "a")["v"], 1)
        self.assertEqual(engine.get("c", "c")["v"], 3)
        engine.close()

    def test_uncommitted_wal_ops_are_ignored(self):
        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        engine.put("c", "a", {"v": 1})
        wal_rel = engine.stats()["wal_file"]
        engine.close(flush=False)

        path = os.path.join(self.root, wal_rel)
        append_raw_put(path, 99, "c", "ghost", {"v": 99})

        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        self.assertEqual(engine.get("c", "a")["v"], 1)
        self.assertIsNone(engine.get("c", "ghost"))
        engine.put("c", "b", {"v": 2})
        engine.close()
        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        self.assertIsNone(engine.get("c", "ghost"))
        self.assertEqual(engine.get("c", "b")["v"], 2)
        engine.close()

    def test_multi_document_transaction_survives_reopen(self):
        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        with engine.transaction() as tx:
            tx.put("orders", "o1", {"total": 100})
            tx.put("orders", "o2", {"total": 200})
        engine.close(flush=False)
        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        self.assertEqual(engine.get("orders", "o1")["total"], 100)
        self.assertEqual(engine.get("orders", "o2")["total"], 200)
        engine.close()

    def test_checkpoint_then_reopen(self):
        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        for index in range(50):
            engine.put("c", f"k{index}", {"v": index})
        old_wal = engine.stats()["wal_file"]
        engine.flush()
        new_wal = engine.stats()["wal_file"]
        self.assertNotEqual(old_wal, new_wal)
        self.assertFalse(os.path.exists(os.path.join(self.root, old_wal)))
        engine.close()
        engine = JsonEngine(self.root, memtable_bytes=1 << 20, sync_writes=True)
        self.assertEqual(engine.count("c"), 50)
        engine.close()


if __name__ == "__main__":
    unittest.main()
