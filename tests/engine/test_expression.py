import datetime
import unittest
from decimal import Decimal

from jsonlite_engine.engine.expression import ExpressionError, evaluate


class ExpressionTests(unittest.TestCase):
    def test_decimal_math(self):
        value = evaluate(
            "price * quantity + tax",
            {
                "price": Decimal("19.90"),
                "quantity": 3,
                "tax": Decimal("1.30"),
            },
        )
        self.assertEqual(value, Decimal("61.00"))
        self.assertEqual(
            evaluate(
                "round(price * 2, 2)",
                {
                    "price": Decimal("10.115"),
                },
            ),
            Decimal("20.23"),
        )

    def test_date_math(self):
        start = datetime.date(2026, 12, 8)
        self.assertEqual(evaluate("start + 30", {"start": start}), datetime.date(2027, 1, 7))
        self.assertEqual(
            evaluate(
                "end - start",
                {
                    "start": start,
                    "end": datetime.date(2027, 1, 7),
                },
            ),
            Decimal("30"),
        )

    def test_security_and_errors(self):
        with self.assertRaises(ExpressionError):
            evaluate("__import__('os')", {})
        with self.assertRaises(ExpressionError):
            evaluate("a.__class__", {"a": 1})
        with self.assertRaises(ExpressionError):
            evaluate("missing + 1", {})


if __name__ == "__main__":
    unittest.main()
