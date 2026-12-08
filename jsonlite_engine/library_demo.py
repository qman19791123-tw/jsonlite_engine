import os
import uuid
from datetime import date, timedelta
from typing import Optional

from .engine.remote_store import RemoteStore
from .engine_store import JsonEngineStore


class LibraryService:
    def __init__(self, root: str = "database/library", *, remote: Optional[str] = None) -> None:
        remote = remote or os.environ.get("LIBRARY_REMOTE")
        if remote:
            host, port = remote.rsplit(":", 1)
            self.db = RemoteStore(host, int(port))
            self.remote = True
        else:
            self.db = JsonEngineStore(root)
            self.remote = False
        self._create_tables()

    def _create_tables(self) -> None:
        self.db.create_table(
            "categories",
            ["name", "description"],
            unique_columns=["name"],
        )
        self.db.create_table(
            "authors",
            ["name", "country"],
            unique_columns=["name"],
        )
        self.db.create_table(
            "books",
            [
                "isbn",
                "title",
                "author_id",
                "category_id",
                "publisher",
                "price",
                "total_copies",
                "available_copies",
                "status",
            ],
            unique_columns=["isbn"],
        )
        self.db.create_table(
            "members",
            ["member_no", "name", "phone", "email", "status"],
            unique_columns=["member_no", "email"],
        )
        self.db.create_table(
            "loans",
            [
                "loan_no",
                "member_id",
                "book_id",
                "loan_date",
                "due_date",
                "return_date",
                "status",
            ],
            unique_columns=["loan_no"],
        )
        self.db.create_table(
            "reservations",
            ["member_id", "book_id", "reserved_at", "status"],
        )
        self.db.create_table(
            "fines",
            ["loan_id", "amount", "paid", "status"],
            unique_columns=["loan_id"],
        )
        self.db.create_table(
            "users",
            ["username", "password_hash", "role", "member_id", "status"],
            unique_columns=["username"],
        )

    def add_category(self, name: str, description: str = "") -> dict:
        return self.db.insert(
            "categories",
            {
                "name": name,
                "description": description,
            },
        )

    def add_author(self, name: str, country: str = "") -> dict:
        return self.db.insert(
            "authors",
            {
                "name": name,
                "country": country,
            },
        )

    def add_book(
        self,
        isbn: str,
        title: str,
        author_id: str,
        category_id: str,
        publisher: str,
        price: float,
        copies: int,
    ) -> dict:
        if copies < 0:
            raise ValueError("图书库存不能小于0")

        return self.db.insert(
            "books",
            {
                "isbn": isbn,
                "title": title,
                "author_id": author_id,
                "category_id": category_id,
                "publisher": publisher,
                "price": price,
                "total_copies": copies,
                "available_copies": copies,
                "status": "available" if copies > 0 else "unavailable",
            },
        )

    def add_member(self, member_no: str, name: str, phone: str, email: str) -> dict:
        return self.db.insert(
            "members",
            {
                "member_no": member_no,
                "name": name,
                "phone": phone,
                "email": email,
                "status": "active",
            },
        )

    def borrow_book(
        self,
        member_id: str,
        book_id: str,
        loan_days: int = 30,
    ) -> dict:
        member = self.db.get("members", member_id)
        if member is None:
            raise LookupError("读者不存在")
        if member.get("status") != "active":
            raise ValueError("读者当前不可借阅")

        book = self.db.get("books", book_id)
        if book is None:
            raise LookupError("图书不存在")

        available = int(book.get("available_copies", 0))
        if available <= 0:
            raise ValueError("图书库存不足")

        active_loan = self.db.find_one(
            "loans",
            {
                "member_id": member_id,
                "book_id": book_id,
                "status": "borrowed",
            },
        )
        if active_loan:
            raise ValueError("该读者已借阅此图书尚未归还")

        today = date.today()
        loan = self.db.insert(
            "loans",
            {
                "loan_no": str(uuid.uuid4()),
                "member_id": member_id,
                "book_id": book_id,
                "loan_date": today.isoformat(),
                "due_date": (today + timedelta(days=loan_days)).isoformat(),
                "return_date": None,
                "status": "borrowed",
            },
        )

        remaining = available - 1
        self.db.update(
            "books",
            book_id,
            {
                "available_copies": remaining,
                "status": "available" if remaining > 0 else "unavailable",
            },
        )
        return loan

    def return_book(self, loan_id: str) -> dict:
        loan = self.db.get("loans", loan_id)
        if loan is None:
            raise LookupError("借阅记录不存在")
        if loan.get("status") == "returned":
            raise ValueError("图书已经归还")

        self.db.update(
            "loans",
            loan_id,
            {
                "return_date": date.today().isoformat(),
                "status": "returned",
            },
        )

        book = self.db.get("books", loan["book_id"])
        if book is not None:
            remaining = int(book.get("available_copies", 0)) + 1
            self.db.update(
                "books",
                loan["book_id"],
                {
                    "available_copies": remaining,
                    "status": "available",
                },
            )

        return self.db.get("loans", loan_id)

    def reserve_book(self, member_id: str, book_id: str) -> dict:
        member = self.db.get("members", member_id)
        book = self.db.get("books", book_id)
        if member is None:
            raise LookupError("读者不存在")
        if book is None:
            raise LookupError("图书不存在")

        existing = self.db.find(
            "reservations",
            {
                "member_id": member_id,
                "book_id": book_id,
                "status": "waiting",
            },
        )
        if existing:
            raise ValueError("该读者已经预约了此图书")

        return self.db.insert(
            "reservations",
            {
                "member_id": member_id,
                "book_id": book_id,
                "reserved_at": date.today().isoformat(),
                "status": "waiting",
            },
        )

    def delete_member(self, member_id: str) -> bool:
        member = self.db.get("members", member_id)
        if member is None:
            raise LookupError("读者不存在")

        active_loans = self.db.find(
            "loans",
            {
                "member_id": member_id,
                "status": "borrowed",
            },
        )
        if active_loans:
            raise ValueError("该读者还有未归还图书，不能删除")

        active_reservations = self.db.find(
            "reservations",
            {
                "member_id": member_id,
                "status": "waiting",
            },
        )
        if active_reservations:
            raise ValueError("该读者还有有效预约，不能删除")

        return self.db.delete("members", member_id)


if __name__ == "__main__":
    library = LibraryService()

    category = library.add_category("计算机科学", "编程、算法和系统")
    author = library.add_author("张三", "中国")

    book = library.add_book(
        isbn="978-0000000001",
        title="Python 数据库实践",
        author_id=author["_id"],
        category_id=category["_id"],
        publisher="示例出版社",
        price=68.0,
        copies=3,
    )

    member = library.add_member(
        member_no="M-0001",
        name="李四",
        phone="13800000000",
        email="lisi@example.com",
    )

    loan = library.borrow_book(member["_id"], book["_id"])

    print("分类：", category)
    print("作者：", author)
    print("图书：", library.db.get("books", book["_id"]))
    print("读者：", member)
    print("借阅：", loan)
