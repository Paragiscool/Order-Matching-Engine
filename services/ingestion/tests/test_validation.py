import os
import sys
import unittest
from decimal import Decimal

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")))

# NOTE: these tests need `pydantic` installed (see requirements.txt) — unlike
# the matching engine's order_book tests, this module is not stdlib-only.
from pydantic import ValidationError  # noqa: E402

from app.models import NewOrderRequest  # noqa: E402
from shared.events import OrderType, Side  # noqa: E402


class TestNewOrderRequestValidation(unittest.TestCase):
    def test_valid_limit_order(self):
        req = NewOrderRequest(
            symbol="BTC-USD", side=Side.BUY, order_type=OrderType.LIMIT, price=Decimal("100"), quantity=Decimal("1")
        )
        self.assertEqual(req.quantity, Decimal("1"))

    def test_negative_quantity_rejected(self):
        with self.assertRaises(ValidationError):
            NewOrderRequest(
                symbol="BTC-USD", side=Side.BUY, order_type=OrderType.LIMIT,
                price=Decimal("100"), quantity=Decimal("-1"),
            )

    def test_zero_quantity_rejected(self):
        with self.assertRaises(ValidationError):
            NewOrderRequest(
                symbol="BTC-USD", side=Side.BUY, order_type=OrderType.LIMIT,
                price=Decimal("100"), quantity=Decimal("0"),
            )

    def test_negative_price_rejected(self):
        with self.assertRaises(ValidationError):
            NewOrderRequest(
                symbol="BTC-USD", side=Side.BUY, order_type=OrderType.LIMIT,
                price=Decimal("-5"), quantity=Decimal("1"),
            )

    def test_market_order_allows_missing_price(self):
        req = NewOrderRequest(symbol="BTC-USD", side=Side.SELL, order_type=OrderType.MARKET, quantity=Decimal("2"))
        self.assertIsNone(req.price)


if __name__ == "__main__":
    unittest.main()
