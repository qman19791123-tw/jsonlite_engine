import shutil
import socket
import tempfile
import threading
import time
import unittest

from jsonlite_engine.engine.client import LocalClient, RemoteClient
from jsonlite_engine.engine.service import EngineService


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class ServiceTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jdb-service-")

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_local_client_crud_and_aggregate(self):
        client = LocalClient(self.root)
        try:
            client.call("create_table", table="items", columns=["name", "amount"])
            client.call("put", table="items", doc_id="a", document={"name": "a", "amount": 10})
            client.call("put", table="items", doc_id="b", document={"name": "b", "amount": 20})
            self.assertEqual(client.call("count", table="items"), 2)
            self.assertEqual(client.call("aggregate", table="items", column="amount", agg="sum"), 30)
            self.assertEqual(len(client.call("find", table="items")), 2)
            client.call("delete", table="items", doc_id="a")
            self.assertEqual(client.call("count", table="items"), 1)
        finally:
            client.close()

    def test_remote_service(self):
        port = free_port()
        service = EngineService(
            self.root,
            port=port,
            read_workers=4,
            write_queue_size=32,
            rate_per_second=1000,
            rate_burst=1000,
        )
        thread = threading.Thread(target=service.serve_forever, daemon=True)
        thread.start()
        client = None
        try:
            deadline = time.time() + 5
            while time.time() < deadline:
                try:
                    client = RemoteClient("127.0.0.1", port, timeout=1)
                    break
                except OSError:
                    time.sleep(0.03)
            self.assertIsNotNone(client)
            assert client is not None
            client.call("create_table", table="items", columns=["name", "amount"])
            created = client.call("put", table="items", doc_id="a", document={"name": "a", "amount": 10})
            self.assertEqual(created["name"], "a")
            self.assertEqual(client.call("get", table="items", doc_id="a")["amount"], 10)
            self.assertEqual(client.call("count", table="items"), 1)
            client.call("update", table="items", doc_id="a", document={"amount": 11})
            self.assertEqual(client.call("get", table="items", doc_id="a")["amount"], 11)
        finally:
            if client is not None:
                client.close()
            service.stop()
            thread.join(timeout=5)
            service.close()

    def test_rate_limit(self):
        port = free_port()
        service = EngineService(
            self.root,
            port=port,
            rate_per_second=0.01,
            rate_burst=1,
        )
        thread = threading.Thread(target=service.serve_forever, daemon=True)
        thread.start()
        client = None
        try:
            deadline = time.time() + 5
            while time.time() < deadline:
                try:
                    client = RemoteClient("127.0.0.1", port, timeout=1)
                    break
                except OSError:
                    time.sleep(0.03)
            assert client is not None
            client.call("ping")
            with self.assertRaises(Exception) as ctx:
                client.call("ping")
            self.assertEqual(getattr(ctx.exception, "code", ""), "rate_limited")
        finally:
            if client is not None:
                client.close()
            service.stop()
            thread.join(timeout=5)
            service.close()


if __name__ == "__main__":
    unittest.main()
