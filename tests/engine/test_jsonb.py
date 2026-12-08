import datetime
import json
import unittest
import uuid
from decimal import Decimal

from jsonlite_engine.engine import jsonb


class JSONBTests(unittest.TestCase):
    def test_roundtrip(self):
        values = [
            None,
            True,
            False,
            0,
            1,
            -1,
            127,
            128,
            -128,
            2**100,
            -(2**100),
            0.0,
            1.5,
            -3.25,
            "",
            "ascii",
            "中文",
            "emoji 😀",
            "line\nbreak",
            'quote"slash\\',
            [],
            [1, "two", None, False],
            {},
            {"a": 1, "b": [2, 3], "c": {"d": "中文"}},
            {"unicode": "值", "nested": [{"x": 1}, {"y": [True, None]}]},
            Decimal("1234567890.123456789"),
            datetime.date(2026, 12, 8),
            datetime.datetime(2026, 12, 8, 12, 30, 45, 123456, tzinfo=datetime.timezone.utc),
            uuid.UUID("12345678-1234-5678-1234-567812345678"),
        ]
        for value in values:
            with self.subTest(value=value):
                encoded = jsonb.dumps(value)
                self.assertEqual(jsonb.loads(encoded), value)

    def test_compact(self):
        value = {"name": "测试商品", "price": 1999, "tags": ["a", "b", "c"]}
        self.assertLess(len(jsonb.dumps(value)), len(json.dumps(value)))

    def test_float_and_big_int(self):
        self.assertEqual(jsonb.loads(jsonb.dumps(1.25)), 1.25)
        big = 10**100
        self.assertEqual(jsonb.loads(jsonb.dumps(big)), big)

    def test_invalid_trailing_bytes(self):
        with self.assertRaises(jsonb.JSONBError):
            jsonb.loads(jsonb.dumps({"a": 1}) + b"\x00")

    def test_invalid_type(self):
        with self.assertRaises(jsonb.JSONBError):
            jsonb.dumps({1: "bad key"})
        with self.assertRaises(jsonb.JSONBError):
            jsonb.dumps(object())

    def test_depth_limit(self):
        value = {}
        current = value
        for _ in range(jsonb.MAX_DEPTH + 2):
            child = {}
            current["x"] = child
            current = child
        with self.assertRaises(jsonb.JSONBError):
            jsonb.dumps(value)


if __name__ == "__main__":
    unittest.main()
