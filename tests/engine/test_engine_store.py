import datetime
import os
import shutil
import tempfile
import unittest
import uuid
from decimal import Decimal

from jsonlite_engine import JsonDatabase
from jsonlite_engine.engine_store import JsonEngineStore


class EngineStoreTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jdb-store-")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_crud_query_sort_blob(self):
        store = JsonEngineStore(self.root, blob_threshold=50)
        try:
            store.create_table("items", ["name", "price", "status", "note"], ["name"])
            a = store.insert("items", {"name": "a", "price": 3, "status": "ok", "note": "x" * 200})
            store.insert("items", {"name": "b", "price": 1, "status": "ok", "note": "short"})
            store.insert("items", {"name": "c", "price": 2, "status": "off", "note": "short"})
            self.assertTrue(os.path.isdir(os.path.join(self.root, "blobs", "items")))
            raw = store.get("items", a["_id"])
            self.assertIn("$blob", raw["note"])
            self.assertEqual(len(store.read_blob("items", a["_id"], "note")), 200)

            self.assertEqual(store.count("items"), 3)
            self.assertEqual(store.count("items", {"status": "ok"}), 2)
            prices = [record["price"] for record in store.find("items", sort_by="price", reverse=True)]
            self.assertEqual(prices, [3, 2, 1])
            page = store.find("items", {"status": "ok"}, sort_by="price", limit=1, offset=1)
            self.assertEqual(page[0]["name"], "a")

            with self.assertRaises(ValueError):
                store.insert("items", {"name": "a", "price": 9})

            updated = store.update("items", a["_id"], {"price": 4})
            self.assertEqual(updated["price"], 4)
            self.assertEqual(store.get("items", a["_id"], resolve_blobs=True)["note"], "x" * 200)

            blob_dir = os.path.join(self.root, "blobs", "items")
            self.assertEqual(len(os.listdir(blob_dir)), 1)
            store.update("items", a["_id"], {"note": "short now"})
            self.assertEqual(store.gc_blobs("items"), 1)
            self.assertFalse(os.path.exists(os.path.join(blob_dir, raw["note"]["$blob"])))

            self.assertTrue(store.delete("items", a["_id"]))
            self.assertIsNone(store.get("items", a["_id"]))
        finally:
            store.close()

        store = JsonEngineStore(self.root, blob_threshold=50)
        try:
            self.assertEqual(store.count("items"), 2)
            self.assertEqual(store.list_tables(), ["items"])
            self.assertEqual(
                store.read_table("items")["columns"],
                ["name", "price", "status", "note"],
            )
        finally:
            store.close()

    def test_extended_types_and_aggregate(self):
        store = JsonEngineStore(self.root)
        try:
            store.create_table("payments", ["amount", "paid_at", "ref"])
            token = uuid.uuid4()
            store.insert(
                "payments",
                {
                    "amount": Decimal("10.10"),
                    "paid_at": datetime.date(2026, 12, 8),
                    "ref": token,
                },
            )
            store.insert(
                "payments",
                {
                    "amount": Decimal("20.20"),
                    "paid_at": datetime.datetime(
                        2026,
                        12,
                        9,
                        10,
                        30,
                        tzinfo=datetime.timezone.utc,
                    ),
                    "ref": uuid.uuid4(),
                },
            )
            rows = store.find("payments", sort_by="paid_at")
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["amount"], Decimal("10.10"))
            self.assertEqual(rows[0]["paid_at"], datetime.date(2026, 12, 8))
            self.assertEqual(rows[0]["ref"], token)
            self.assertEqual(store.aggregate("payments", "amount", "sum"), Decimal("30.30"))
            self.assertEqual(store.aggregate("payments", "amount", "avg"), Decimal("15.15"))
            self.assertEqual(
                store.aggregate(
                    "payments",
                    "amount",
                    "sum",
                    {"paid_at": {"$gte": datetime.date(2026, 12, 9)}},
                ),
                Decimal("20.20"),
            )
        finally:
            store.close()

    def test_empty_id_and_unknown_table(self):
        store = JsonEngineStore(self.root)
        try:
            self.assertIsNone(store.get("missing", "x"))
            self.assertIsNone(store.get("items", ""))
            self.assertEqual(store.find("missing"), [])
            self.assertIsNone(store.find_one("missing", {"a": 1}))
            self.assertFalse(store.delete("missing", "x"))
            self.assertEqual(store.count("missing"), 0)
        finally:
            store.close()

    def test_migrate_legacy_database(self):
        legacy = JsonDatabase(self.root, async_flush=False, blob_threshold=50, auto_migrate_blobs=False)
        legacy.create_table("posts", ["title", "content"], ["title"])
        record = legacy.insert("posts", {"title": "old", "content": "y" * 200})
        legacy.close()

        store = JsonEngineStore(self.root, blob_threshold=50)
        try:
            self.assertEqual(store.list_tables(), ["posts"])
            self.assertEqual(store.count("posts"), 1)
            migrated = store.get("posts", record["_id"])
            self.assertEqual(migrated["title"], "old")
            self.assertIn("$blob", migrated["content"])
            self.assertEqual(len(store.read_blob("posts", record["_id"], "content")), 200)
            # 新数据落在引擎目录，旧目录保留作为备份。
            self.assertTrue(os.path.exists(os.path.join(self.root, "manifest.json")))
            self.assertTrue(os.path.isdir(os.path.join(self.root, "segments")))
        finally:
            store.close()

    def test_indexes_and_unique_metadata(self):
        store = JsonEngineStore(self.root)
        try:
            store.create_table("t", ["name", "age"], ["name"])
            store.create_index("t", "age")
            store.insert("t", {"name": "a", "age": 1})
            store.insert("t", {"name": "b", "age": 1})
            info = store.read_table("t")
            self.assertEqual(info["indexed_columns"]["hash"], ["age"])
            self.assertEqual(info["indexed_columns"]["order"], ["age"])
            indexes = store.list_indexes("t")
            self.assertEqual(indexes["hash"]["age"], 2)
            with self.assertRaises(ValueError):
                store.set_unique_columns("t", ["age"])
        finally:
            store.close()

    def test_drop_table(self):
        store = JsonEngineStore(self.root)
        try:
            store.create_table("t", ["name"])
            store.insert("t", {"name": "a"})
            self.assertTrue(store.drop_table("t"))
            self.assertEqual(store.list_tables(), [])
            self.assertFalse(store.has_table("t"))
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
