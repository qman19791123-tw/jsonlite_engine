import shutil
import tempfile
import threading
import unittest

from jsonlite_engine.engine import JsonEngine
from jsonlite_engine.engine.errors import ValidationError


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jdb-engine-")
        self.engine = JsonEngine(
            self.root,
            cache_bytes=64 * 1024,
            memtable_bytes=4096,
            sync_writes=True,
        )

    def tearDown(self):
        try:
            self.engine.close()
        except Exception:
            pass
        shutil.rmtree(self.root, ignore_errors=True)

    def test_put_get_update_delete(self):
        self.engine.create_collection("products")
        self.engine.put("products", "p1", {"name": "苹果", "price": 10})
        self.assertEqual(self.engine.get("products", "p1")["price"], 10)
        self.assertTrue(self.engine.exists("products", "p1"))

        self.engine.put("products", "p1", {"name": "苹果", "price": 12})
        self.assertEqual(self.engine.get("products", "p1")["price"], 12)

        self.assertTrue(self.engine.delete("products", "p1"))
        self.assertIsNone(self.engine.get("products", "p1"))
        self.assertFalse(self.engine.exists("products", "p1"))
        self.assertFalse(self.engine.delete("products", "p1"))

    def test_document_is_copied(self):
        source = {"tags": ["a"], "meta": {"x": 1}}
        self.engine.put("c", "d", source)
        source["tags"].append("mutated")
        self.assertEqual(self.engine.get("c", "d")["tags"], ["a"])

        got = self.engine.get("c", "d")
        got["tags"].append("mutated")
        self.assertEqual(self.engine.get("c", "d")["tags"], ["a"])

    def test_scan_and_count(self):
        for index in range(5):
            self.engine.put("c", f"k{index}", {"value": index})
        self.engine.delete("c", "k2")
        self.assertEqual(self.engine.count("c"), 4)
        items = self.engine.scan("c", limit=10)
        self.assertEqual(len(items), 4)
        self.assertNotIn("k2", [doc_id for doc_id, _ in items])
        page = self.engine.scan("c", limit=2, offset=1)
        self.assertEqual(len(page), 2)

    def test_transaction_commit_and_rollback(self):
        with self.engine.transaction() as tx:
            tx.put("c", "a", {"v": 1})
            tx.put("c", "b", {"v": 2})
            self.assertEqual(tx.get("c", "a")["v"], 1)
            self.assertTrue(tx.exists("c", "b"))
        self.assertEqual(self.engine.count("c"), 2)

        with self.assertRaises(RuntimeError):
            with self.engine.transaction() as tx:
                tx.put("c", "rollback", {"v": 3})
                raise RuntimeError("boom")
        self.assertIsNone(self.engine.get("c", "rollback"))

        tx = self.engine.begin()
        tx.put("c", "manual", {"v": 4})
        tx.commit()
        self.assertEqual(self.engine.get("c", "manual")["v"], 4)

    def test_transaction_delete_and_read_your_writes(self):
        self.engine.put("c", "a", {"v": 1})
        with self.engine.transaction() as tx:
            tx.delete("c", "a")
            self.assertIsNone(tx.get("c", "a"))
            self.assertFalse(tx.exists("c", "a"))
            tx.put("c", "a", {"v": 2})
            self.assertEqual(tx.get("c", "a")["v"], 2)
        self.assertEqual(self.engine.get("c", "a")["v"], 2)

    def test_mvcc_snapshot_reads(self):
        self.engine.put("c", "a", {"v": 1})
        with self.engine.snapshot() as snap:
            self.engine.put("c", "a", {"v": 2})
            self.engine.flush()
            self.assertEqual(snap.get("c", "a")["v"], 1)
            self.assertEqual(self.engine.get("c", "a")["v"], 2)
            with self.assertRaises(Exception):
                self.engine.compact()
        with self.engine.snapshot() as snap:
            self.assertEqual(snap.get("c", "a")["v"], 2)

    def test_write_conflict_and_row_locks(self):
        from jsonlite_engine.engine.errors import (
            DeadlockError,
            TransactionConflictError,
            TransactionError,
        )

        self.engine.put("c", "a", {"v": 0})
        tx1 = self.engine.begin()
        tx2 = self.engine.begin()
        try:
            self.assertEqual(tx2.get("c", "a")["v"], 0)
            tx1.put("c", "a", {"v": 1})
            tx1.commit()
            tx2.put("c", "a", {"v": 2})
            with self.assertRaises(TransactionConflictError):
                tx2.commit()
        finally:
            tx1.rollback()
            tx2.rollback()

        tx1 = self.engine.begin()
        tx2 = self.engine.begin()
        try:
            tx1.lock_row("c", "a")
            with self.assertRaises(TransactionError):
                tx2.lock_row("c", "a", timeout=0.05)
            tx1.rollback()
            tx2.lock_row("c", "a", timeout=0.5)
        finally:
            tx1.rollback()
            tx2.rollback()

        # 死锁：一个事务持 a，另一个持 b，再互相申请。
        tx1 = self.engine.begin()
        tx2 = self.engine.begin()
        try:
            tx1.lock_row("c", "a")
            tx2.lock_row("c", "b")
            errors = []

            def worker(tx, key):
                try:
                    tx.lock_row("c", key, timeout=1.0)
                except Exception as error:
                    errors.append(error)

            threads = [
                threading.Thread(target=worker, args=(tx1, "b")),
                threading.Thread(target=worker, args=(tx2, "a")),
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=3)
            self.assertTrue(any(isinstance(e, DeadlockError) for e in errors))
        finally:
            tx1.rollback()
            tx2.rollback()

    def test_flush_and_reopen(self):
        for index in range(20):
            self.engine.put("c", f"k{index}", {"value": index, "text": "x" * 50})
        self.engine.flush()
        self.assertGreaterEqual(self.engine.stats()["segments"], 1)
        self.engine.close()

        self.engine = JsonEngine(
            self.root,
            cache_bytes=64 * 1024,
            memtable_bytes=4096,
            sync_writes=True,
        )
        self.assertEqual(self.engine.count("c"), 20)
        self.assertEqual(self.engine.get("c", "k7")["value"], 7)
        self.assertIn("c", self.engine.list_collections())

    def test_lsn_above_255_in_segment_footer(self):
        for index in range(300):
            self.engine.put("c", f"k{index}", {"value": index})
        self.engine.flush()
        self.engine.close()
        self.engine = JsonEngine(
            self.root,
            cache_bytes=64 * 1024,
            memtable_bytes=4096,
            sync_writes=True,
        )
        self.assertEqual(self.engine.count("c"), 300)
        self.assertEqual(self.engine.get("c", "k299")["value"], 299)

    def test_validation(self):
        with self.assertRaises(ValidationError):
            self.engine.put("c", "d", ["not", "object"])
        with self.assertRaises(ValidationError):
            self.engine.put("c", "", {"a": 1})
        with self.assertRaises(ValidationError):
            self.engine.put("bad name", "d", {"a": 1})
        with self.assertRaises(ValidationError):
            self.engine.put("c", "d", {"bad": object()})
        with self.assertRaises(ValidationError):
            self.engine.scan("c", limit=10001)

    def test_threaded_writers_are_serialized(self):
        import threading

        errors = []

        def worker(worker_id):
            try:
                for index in range(20):
                    self.engine.put(
                        "threads",
                        f"{worker_id}-{index}",
                        {"worker": worker_id, "index": index},
                    )
            except Exception as error:  # pragma: no cover - 失败时给断言用
                errors.append(error)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(5)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(self.engine.count("threads"), 100)

    def test_collections(self):
        self.engine.create_collection("a")
        self.engine.create_collection("b")
        self.engine.put("c", "d", {"v": 1})
        self.assertEqual(self.engine.list_collections(), ["a", "b", "c"])

    def test_large_document_limit(self):
        root = tempfile.mkdtemp(prefix="jdb-engine-limit-")
        engine = JsonEngine(
            root,
            max_document_bytes=1024,
            memtable_bytes=4096,
            sync_writes=True,
        )
        try:
            with self.assertRaises(ValidationError):
                engine.put("c", "big", {"text": "x" * 5000})
        finally:
            engine.close()
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
