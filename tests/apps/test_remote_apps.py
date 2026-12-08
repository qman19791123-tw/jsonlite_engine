import shutil
import socket
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from jsonlite_engine.engine.remote_store import RemoteStore
from jsonlite_engine.engine.service import EngineService
from jsonlite_engine.forum_service import ForumService
from jsonlite_engine.library_demo import LibraryService


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class RemoteAppTests(unittest.TestCase):
    def _start(self, root):
        port = free_port()
        service = EngineService(
            root,
            port=port,
            read_workers=4,
            write_queue_size=64,
            rate_per_second=1000,
            rate_burst=1000,
        )
        thread = threading.Thread(target=service.serve_forever, daemon=True)
        thread.start()
        time.sleep(0.15)
        return service, thread, f"127.0.0.1:{port}"

    def _stop(self, service, thread):
        service.stop()
        thread.join(timeout=5)
        service.close()

    def test_forum_service_remote(self):
        root = tempfile.mkdtemp(prefix="forum-remote-")
        service, thread, remote = self._start(root)
        forum = None
        try:
            forum = ForumService(root, remote=remote)
            self.assertEqual(forum.stats()["posts"], 2)
            user = forum.authenticate("demo", "demo123")
            category = next(c for c in forum.list_categories() if c["name"] == "技术交流")
            post = forum.create_post(user, category["id"], "远程帖子", "正文" * 20)
            self.assertEqual(forum.get_post(post["id"], count_view=False)["title"], "远程帖子")
            self.assertGreaterEqual(forum.list_posts(keyword="远程")["total"], 1)
        finally:
            if forum is not None:
                forum.db.close()
            self._stop(service, thread)
            shutil.rmtree(root, ignore_errors=True)

    def test_remote_store_concurrent_reads(self):
        root = tempfile.mkdtemp(prefix="remote-concurrent-")
        service, thread, remote = self._start(root)
        store = None
        try:
            host, port = remote.rsplit(":", 1)
            store = RemoteStore(host, int(port))
            store.create_table("items", ["name"])
            for index in range(20):
                store.insert("items", {"name": f"n{index}"})
            with ThreadPoolExecutor(max_workers=16) as pool:
                values = list(pool.map(lambda _index: store.count("items"), range(80)))
            self.assertEqual(values, [20] * 80)
        finally:
            if store is not None:
                store.close()
            self._stop(service, thread)
            shutil.rmtree(root, ignore_errors=True)

    def test_library_service_remote(self):
        root = tempfile.mkdtemp(prefix="library-remote-")
        service, thread, remote = self._start(root)
        library = None
        try:
            library = LibraryService(root, remote=remote)
            category = library.add_category("远程分类")
            author = library.add_author("远程作者")
            book = library.add_book(
                "978-remote",
                "远程图书",
                author["_id"],
                category["_id"],
                "出版社",
                10,
                2,
            )
            member = library.add_member("M-remote", "远程读者", "1", "remote@example.com")
            loan = library.borrow_book(member["_id"], book["_id"])
            self.assertEqual(loan["status"], "borrowed")
            self.assertEqual(library.return_book(loan["_id"])["status"], "returned")
        finally:
            if library is not None:
                library.db.close()
            self._stop(service, thread)
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
