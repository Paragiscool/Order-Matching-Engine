import os
import sys
import unittest
from decimal import Decimal

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.order_book import OrderBook, Side, OrderType, OrderBookError


class TestOrderBookBasics(unittest.TestCase):
    def setUp(self):
        self.book = OrderBook("TEST")

    def test_limit_order_rests_when_no_cross(self):
        result = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("10"), 1.0, price=Decimal("100"))
        self.assertEqual(len(result.fills), 0)
        self.assertTrue(result.rested)
        self.assertEqual(self.book.best_bid(), Decimal("100"))
        self.assertIsNone(self.book.best_ask())

    def test_full_match_exact_quantity(self):
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("10"), 1.0, price=Decimal("100"))
        result = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("10"), 2.0, price=Decimal("100"))
        self.assertEqual(len(result.fills), 1)
        self.assertEqual(result.fills[0].quantity, Decimal("10"))
        self.assertEqual(result.fills[0].price, Decimal("100"))
        self.assertFalse(result.rested)
        self.assertIsNone(self.book.best_bid())
        self.assertIsNone(self.book.best_ask())

    def test_partial_fill_of_resting_order(self):
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("10"), 1.0, price=Decimal("100"))
        result = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("4"), 2.0, price=Decimal("100"))
        self.assertEqual(result.fills[0].quantity, Decimal("4"))
        self.assertFalse(result.rested)
        self.assertEqual(self.book.best_ask(), Decimal("100"))
        self.assertEqual(self.book.depth()["asks"][0][1], Decimal("6"))

    def test_partial_fill_of_incoming_order(self):
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("4"), 1.0, price=Decimal("100"))
        result = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("10"), 2.0, price=Decimal("100"))
        self.assertEqual(result.fills[0].quantity, Decimal("4"))
        self.assertTrue(result.rested)
        self.assertEqual(result.remaining_quantity, Decimal("6"))
        self.assertEqual(self.book.best_bid(), Decimal("100"))

    def test_price_time_priority_same_price_level(self):
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("5"), 1.0, price=Decimal("100"))
        self.book.submit("s2", Side.SELL, OrderType.LIMIT, Decimal("5"), 2.0, price=Decimal("100"))
        result = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), 3.0, price=Decimal("100"))
        self.assertEqual(result.fills[0].maker_order_id, "s1")  # earlier order at same price wins

    def test_price_priority_beats_time_across_levels(self):
        self.book.submit("s_high", Side.SELL, OrderType.LIMIT, Decimal("5"), 1.0, price=Decimal("101"))
        self.book.submit("s_low", Side.SELL, OrderType.LIMIT, Decimal("5"), 2.0, price=Decimal("100"))
        result = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), 3.0, price=Decimal("101"))
        # s_low was submitted SECOND but has the better price, so it must fill first
        self.assertEqual(result.fills[0].maker_order_id, "s_low")
        self.assertEqual(result.fills[0].price, Decimal("100"))

    def test_sweep_multiple_price_levels(self):
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("5"), 1.0, price=Decimal("100"))
        self.book.submit("s2", Side.SELL, OrderType.LIMIT, Decimal("5"), 2.0, price=Decimal("101"))
        result = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("10"), 3.0, price=Decimal("101"))
        self.assertEqual(len(result.fills), 2)
        self.assertEqual(result.fills[0].price, Decimal("100"))
        self.assertEqual(result.fills[1].price, Decimal("101"))
        self.assertFalse(result.rested)

    def test_market_order_matches_without_price(self):
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("5"), 1.0, price=Decimal("100"))
        result = self.book.submit("b1", Side.BUY, OrderType.MARKET, Decimal("5"), 2.0)
        self.assertEqual(len(result.fills), 1)
        self.assertEqual(result.fills[0].price, Decimal("100"))

    def test_market_order_does_not_rest_when_unfilled(self):
        result = self.book.submit("b1", Side.BUY, OrderType.MARKET, Decimal("5"), 1.0)
        self.assertEqual(len(result.fills), 0)
        self.assertFalse(result.rested)
        self.assertIsNone(self.book.best_bid())

    def test_limit_order_does_not_cross_if_price_too_low(self):
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("5"), 1.0, price=Decimal("100"))
        result = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), 2.0, price=Decimal("99"))
        self.assertEqual(len(result.fills), 0)
        self.assertTrue(result.rested)
        self.assertEqual(self.book.best_bid(), Decimal("99"))
        self.assertEqual(self.book.best_ask(), Decimal("100"))  # untouched

    def test_cancel_removes_resting_order(self):
        self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), 1.0, price=Decimal("100"))
        self.assertTrue(self.book.cancel("b1"))
        self.assertIsNone(self.book.best_bid())

    def test_cancel_nonexistent_returns_false(self):
        self.assertFalse(self.book.cancel("nope"))

    def test_cancel_one_of_several_at_same_level(self):
        self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), 1.0, price=Decimal("100"))
        self.book.submit("b2", Side.BUY, OrderType.LIMIT, Decimal("5"), 2.0, price=Decimal("100"))
        self.assertTrue(self.book.cancel("b1"))
        # b2 should still be there and still tradeable
        result = self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("5"), 3.0, price=Decimal("100"))
        self.assertEqual(result.fills[0].maker_order_id, "b2")

    def test_invalid_quantity_raises(self):
        with self.assertRaises(OrderBookError):
            self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("0"), 1.0, price=Decimal("100"))
        with self.assertRaises(OrderBookError):
            self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("-5"), 1.0, price=Decimal("100"))

    def test_invalid_limit_price_raises(self):
        with self.assertRaises(OrderBookError):
            self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), 1.0, price=None)
        with self.assertRaises(OrderBookError):
            self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), 1.0, price=Decimal("0"))

    def test_heap_survives_repeated_empty_and_refill_at_same_price(self):
        # Exercises the lazy-deletion path more than once at the same price level.
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("5"), 1.0, price=Decimal("100"))
        self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), 2.0, price=Decimal("100"))  # fully drains level
        self.assertIsNone(self.book.best_ask())
        self.book.submit("s2", Side.SELL, OrderType.LIMIT, Decimal("3"), 3.0, price=Decimal("100"))  # re-enters same price
        self.assertEqual(self.book.best_ask(), Decimal("100"))
        result = self.book.submit("b2", Side.BUY, OrderType.LIMIT, Decimal("3"), 4.0, price=Decimal("100"))
        self.assertEqual(result.fills[0].maker_order_id, "s2")

    def test_fill_tracks_maker_quantities_across_multiple_takers(self):
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("10"), 1.0, price=Decimal("100"))

        r1 = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("3"), 2.0, price=Decimal("100"))
        self.assertEqual(len(r1.fills), 1)
        self.assertEqual(r1.fills[0].maker_filled_quantity, Decimal("3"))
        self.assertEqual(r1.fills[0].maker_remaining_quantity, Decimal("7"))

        r2 = self.book.submit("b2", Side.BUY, OrderType.LIMIT, Decimal("4"), 3.0, price=Decimal("100"))
        self.assertEqual(len(r2.fills), 1)
        self.assertEqual(r2.fills[0].maker_filled_quantity, Decimal("7"))
        self.assertEqual(r2.fills[0].maker_remaining_quantity, Decimal("3"))

    def test_fill_preserves_original_quantity_after_partial_entry_rest(self):
        self.book.submit("s1", Side.SELL, OrderType.LIMIT, Decimal("4"), 1.0, price=Decimal("100"))
        entry = self.book.submit("b1", Side.BUY, OrderType.LIMIT, Decimal("10"), 2.0, price=Decimal("100"))
        self.assertTrue(entry.rested)
        self.assertEqual(entry.remaining_quantity, Decimal("6"))

        r1 = self.book.submit("s2", Side.SELL, OrderType.LIMIT, Decimal("3"), 3.0, price=Decimal("100"))
        self.assertEqual(r1.fills[0].maker_order_id, "b1")
        self.assertEqual(r1.fills[0].maker_filled_quantity, Decimal("7"))
        self.assertEqual(r1.fills[0].maker_remaining_quantity, Decimal("3"))

        r2 = self.book.submit("s3", Side.SELL, OrderType.LIMIT, Decimal("3"), 4.0, price=Decimal("100"))
        self.assertEqual(r2.fills[0].maker_order_id, "b1")
        self.assertEqual(r2.fills[0].maker_filled_quantity, Decimal("10"))
        self.assertEqual(r2.fills[0].maker_remaining_quantity, Decimal("0"))


if __name__ == "__main__":
    unittest.main()
