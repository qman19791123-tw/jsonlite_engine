import shutil
import tempfile
import unittest

from jsonlite_engine.forum_service import ForumService
from jsonlite_engine.library_demo import LibraryService


class ForumServiceTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="forum-service-")
        self.forum = ForumService(self.root)

    def tearDown(self):
        try:
            self.forum.db.close()
        except Exception:
            pass
        shutil.rmtree(self.root, ignore_errors=True)

    def test_seed_and_core_flow(self):
        self.assertEqual(self.forum.stats()["users"], 2)
        self.assertEqual(self.forum.stats()["posts"], 2)

        user = self.forum.register("tester", "secret123", "测试用户")
        session = self.forum.create_session(user["_id"])
        self.assertIsNotNone(self.forum.resolve_session(session))

        category = next(c for c in self.forum.list_categories() if c["name"] == "技术交流")
        post = self.forum.create_post(user, category["id"], "测试帖子", "正文" * 100)
        self.assertGreater(post["reply_count"], -1)
        detail = self.forum.get_post(post["id"], count_view=False)
        self.assertEqual(detail["content"], "正文" * 100)
        self.assertEqual(detail["author"]["username"], "tester")

        reply = self.forum.add_reply(user, post["id"], "一条回复")
        self.assertEqual(reply["floor"], 1)
        self.assertEqual(self.forum.list_replies(post["id"])["total"], 1)

        liked = self.forum.toggle_like(user, post["id"])
        self.assertTrue(liked["liked"])
        self.assertEqual(liked["like_count"], 1)

        self.assertGreaterEqual(self.forum.list_posts(keyword="测试帖子")["total"], 1)
        self.assertGreaterEqual(self.forum.list_posts(sort="hot")["total"], 1)

        self.forum.delete_post(user, post["id"])
        self.assertIsNone(self.forum.db.get("posts", post["id"]))

    def test_admin_and_password(self):
        admin = self.forum.authenticate("admin", "admin123")
        self.assertEqual(admin["role"], "admin")
        self.forum.change_password(admin, "admin123", "newpass123")
        self.assertIsNotNone(self.forum.authenticate("admin", "newpass123"))


class LibraryServiceTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="library-service-")
        self.library = LibraryService(self.root)
        self.category = self.library.add_category("计算机")
        self.author = self.library.add_author("作者")
        self.book = self.library.add_book(
            "978-1",
            "测试书",
            self.author["_id"],
            self.category["_id"],
            "出版社",
            68.0,
            2,
        )
        self.member = self.library.add_member("M-1", "读者", "13800000000", "reader@example.com")

    def tearDown(self):
        try:
            self.library.db.close()
        except Exception:
            pass
        shutil.rmtree(self.root, ignore_errors=True)

    def test_borrow_return_reserve(self):
        loan = self.library.borrow_book(self.member["_id"], self.book["_id"])
        self.assertEqual(loan["status"], "borrowed")
        self.assertEqual(self.library.db.get("books", self.book["_id"])["available_copies"], 1)
        with self.assertRaises(ValueError):
            self.library.borrow_book(self.member["_id"], self.book["_id"])

        returned = self.library.return_book(loan["_id"])
        self.assertEqual(returned["status"], "returned")
        self.assertEqual(self.library.db.get("books", self.book["_id"])["available_copies"], 2)

        reservation = self.library.reserve_book(self.member["_id"], self.book["_id"])
        self.assertEqual(reservation["status"], "waiting")
        with self.assertRaises(ValueError):
            self.library.delete_member(self.member["_id"])

    def test_unique_and_lookup(self):
        with self.assertRaises(ValueError):
            self.library.add_book(
                "978-1",
                "重复 ISBN",
                self.author["_id"],
                self.category["_id"],
                "",
                10,
                1,
            )
        self.assertEqual(len(self.library.db.find("books", {"isbn": "978-1"})), 1)
        self.assertEqual(len(self.library.db.find("books", {"title": {"$ne": "不存在"}})), 1)


if __name__ == "__main__":
    unittest.main()
