import os
import sys
import unittest
from decimal import Decimal
from typing import Optional

_SERVICE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
for _path in (_SERVICE_DIR, _REPO_ROOT):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from app.engine import SymbolEngine  # noqa: E402
from shared.events import CancelOrderEvent, NewOrderEvent, OrderType, Side  # noqa: E402


class TestSymbolEngine(unittest.TestCase):
    def setUp(self):
        self.engine = SymbolEngine()

    def _new_order(
        self,
        order_id: str,
        side: Side,
        order_type: OrderType,
        quantity: Decimal,
        price: Optional[Decimal] = None,
        symbol: str = "BTC-USD",
        timestamp: float = 1.0,
    ) -> NewOrderEvent:
        return NewOrderEvent(
            order_id=order_id,
            symbol=symbol,
            side=side,
            order_type=order_type,
            price=price,
            quantity=quantity,
            timestamp=timestamp,
        )

    def _cancel_order(
        self,
        order_id: str,
        symbol: str = "BTC-USD",
        timestamp: float = 2.0,
    ) -> CancelOrderEvent:
        return CancelOrderEvent(order_id=order_id, symbol=symbol, timestamp=timestamp)

    def test_limit_order_rests_with_no_match(self):
        trades, updates = self.engine.handle_new_order(
            self._new_order("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), price=Decimal("100"))
        )
        self.assertEqual(len(trades), 0)
        self.assertEqual(len(updates), 1)
        update = updates[0]
        self.assertEqual(update.order_id, "b1")
        self.assertEqual(update.status, "OPEN")
        self.assertEqual(update.filled_quantity, Decimal("0"))
        self.assertEqual(update.remaining_quantity, Decimal("5"))

    def test_limit_order_partially_filled(self):
        self.engine.handle_new_order(
            self._new_order("s1", Side.SELL, OrderType.LIMIT, Decimal("3"), price=Decimal("100"), timestamp=1.0)
        )
        trades, updates = self.engine.handle_new_order(
            self._new_order("b1", Side.BUY, OrderType.LIMIT, Decimal("8"), price=Decimal("100"), timestamp=2.0)
        )
        self.assertEqual(len(trades), 1)
        fill_sum = sum((t.quantity for t in trades), Decimal("0"))
        self.assertEqual(fill_sum, Decimal("3"))
        self.assertEqual(len(updates), 2)
        taker_update, maker_update = updates
        self.assertEqual(taker_update.order_id, "b1")
        self.assertEqual(taker_update.status, "PARTIALLY_FILLED")
        self.assertEqual(taker_update.filled_quantity, fill_sum)
        self.assertEqual(taker_update.remaining_quantity, Decimal("8") - fill_sum)
        self.assertEqual(maker_update.order_id, "s1")
        self.assertEqual(maker_update.status, "FILLED")
        self.assertEqual(maker_update.filled_quantity, Decimal("3"))
        self.assertEqual(maker_update.remaining_quantity, Decimal("0"))

    def test_limit_order_fully_filled(self):
        self.engine.handle_new_order(
            self._new_order("s1", Side.SELL, OrderType.LIMIT, Decimal("5"), price=Decimal("100"), timestamp=1.0)
        )
        trades, updates = self.engine.handle_new_order(
            self._new_order("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), price=Decimal("100"), timestamp=2.0)
        )
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0].quantity, Decimal("5"))
        self.assertEqual(len(updates), 2)
        taker_update, maker_update = updates
        self.assertEqual(taker_update.order_id, "b1")
        self.assertEqual(taker_update.status, "FILLED")
        self.assertEqual(taker_update.filled_quantity, Decimal("5"))
        self.assertEqual(taker_update.remaining_quantity, Decimal("0"))
        self.assertEqual(maker_update.order_id, "s1")
        self.assertEqual(maker_update.status, "FILLED")
        self.assertEqual(maker_update.filled_quantity, Decimal("5"))
        self.assertEqual(maker_update.remaining_quantity, Decimal("0"))

    def test_market_order_on_empty_book_cancelled(self):
        trades, updates = self.engine.handle_new_order(
            self._new_order("m1", Side.BUY, OrderType.MARKET, Decimal("4"))
        )
        self.assertEqual(len(trades), 0)
        self.assertEqual(len(updates), 1)
        update = updates[0]
        self.assertEqual(update.order_id, "m1")
        self.assertEqual(update.status, "CANCELLED")
        self.assertEqual(update.filled_quantity, Decimal("0"))
        self.assertEqual(update.remaining_quantity, Decimal("0"))

    def test_market_order_partially_filled_insufficient_liquidity(self):
        self.engine.handle_new_order(
            self._new_order("s1", Side.SELL, OrderType.LIMIT, Decimal("2"), price=Decimal("100"), timestamp=1.0)
        )
        self.engine.handle_new_order(
            self._new_order("s2", Side.SELL, OrderType.LIMIT, Decimal("1.5"), price=Decimal("101"), timestamp=2.0)
        )
        trades, updates = self.engine.handle_new_order(
            self._new_order("m1", Side.BUY, OrderType.MARKET, Decimal("10"), timestamp=3.0)
        )
        self.assertEqual(len(trades), 2)
        fill_sum = sum((t.quantity for t in trades), Decimal("0"))
        self.assertEqual(fill_sum, Decimal("3.5"))
        self.assertEqual(len(updates), 3)
        taker_update, maker1_update, maker2_update = updates
        self.assertEqual(taker_update.order_id, "m1")
        self.assertEqual(taker_update.status, "PARTIALLY_FILLED")
        self.assertEqual(taker_update.filled_quantity, fill_sum)
        self.assertEqual(taker_update.remaining_quantity, Decimal("0"))
        self.assertEqual(maker1_update.order_id, "s1")
        self.assertEqual(maker1_update.status, "FILLED")
        self.assertEqual(maker1_update.filled_quantity, Decimal("2"))
        self.assertEqual(maker1_update.remaining_quantity, Decimal("0"))
        self.assertEqual(maker2_update.order_id, "s2")
        self.assertEqual(maker2_update.status, "FILLED")
        self.assertEqual(maker2_update.filled_quantity, Decimal("1.5"))
        self.assertEqual(maker2_update.remaining_quantity, Decimal("0"))

    def test_market_order_fully_filled(self):
        self.engine.handle_new_order(
            self._new_order("s1", Side.SELL, OrderType.LIMIT, Decimal("4"), price=Decimal("100"), timestamp=1.0)
        )
        self.engine.handle_new_order(
            self._new_order("s2", Side.SELL, OrderType.LIMIT, Decimal("6"), price=Decimal("101"), timestamp=2.0)
        )
        trades, updates = self.engine.handle_new_order(
            self._new_order("m1", Side.BUY, OrderType.MARKET, Decimal("7"), timestamp=3.0)
        )
        self.assertEqual(len(trades), 2)
        self.assertEqual(sum((t.quantity for t in trades), Decimal("0")), Decimal("7"))
        self.assertEqual(len(updates), 3)
        taker_update, maker1_update, maker2_update = updates
        self.assertEqual(taker_update.order_id, "m1")
        self.assertEqual(taker_update.status, "FILLED")
        self.assertEqual(taker_update.filled_quantity, Decimal("7"))
        self.assertEqual(taker_update.remaining_quantity, Decimal("0"))
        self.assertEqual(maker1_update.order_id, "s1")
        self.assertEqual(maker1_update.status, "FILLED")
        self.assertEqual(maker1_update.filled_quantity, Decimal("4"))
        self.assertEqual(maker1_update.remaining_quantity, Decimal("0"))
        self.assertEqual(maker2_update.order_id, "s2")
        self.assertEqual(maker2_update.status, "PARTIALLY_FILLED")
        self.assertEqual(maker2_update.filled_quantity, Decimal("3"))
        self.assertEqual(maker2_update.remaining_quantity, Decimal("3"))

    def test_invalid_limit_order_without_price_rejected(self):
        trades, updates = self.engine.handle_new_order(
            self._new_order("bad1", Side.BUY, OrderType.LIMIT, Decimal("5"), price=None)
        )
        self.assertEqual(len(trades), 0)
        self.assertEqual(len(updates), 1)
        update = updates[0]
        self.assertEqual(update.order_id, "bad1")
        self.assertEqual(update.status, "REJECTED")
        self.assertEqual(update.filled_quantity, Decimal("0"))
        self.assertEqual(update.remaining_quantity, Decimal("0"))

    def test_invalid_zero_quantity_rejected(self):
        trades, updates = self.engine.handle_new_order(
            self._new_order("bad2", Side.SELL, OrderType.MARKET, Decimal("0"))
        )
        self.assertEqual(len(trades), 0)
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0].status, "REJECTED")

    def test_cancel_existing_and_unknown_order(self):
        self.engine.handle_new_order(
            self._new_order("b1", Side.BUY, OrderType.LIMIT, Decimal("5"), price=Decimal("100"))
        )

        cancel_ok = self.engine.handle_cancel(self._cancel_order("b1"))
        self.assertEqual(len(cancel_ok), 1)
        self.assertEqual(cancel_ok[0].order_id, "b1")
        self.assertEqual(cancel_ok[0].status, "CANCELLED")
        self.assertEqual(cancel_ok[0].filled_quantity, Decimal("0"))
        self.assertEqual(cancel_ok[0].remaining_quantity, Decimal("0"))

        cancel_missing = self.engine.handle_cancel(self._cancel_order("b1"))
        self.assertEqual(len(cancel_missing), 1)
        self.assertEqual(cancel_missing[0].order_id, "b1")
        self.assertEqual(cancel_missing[0].status, "CANCEL_REJECTED")

        cancel_unknown = self.engine.handle_cancel(self._cancel_order("never-existed"))
        self.assertEqual(len(cancel_unknown), 1)
        self.assertEqual(cancel_unknown[0].status, "CANCEL_REJECTED")

    def test_trade_id_and_buy_sell_assignment_for_buy_and_sell_takers(self):
        # Case 1: BUY taker matching two resting SELL makers
        self.engine.handle_new_order(
            self._new_order("sell-m1", Side.SELL, OrderType.LIMIT, Decimal("2"), price=Decimal("100"), timestamp=1.0)
        )
        self.engine.handle_new_order(
            self._new_order("sell-m2", Side.SELL, OrderType.LIMIT, Decimal("3"), price=Decimal("101"), timestamp=2.0)
        )
        buy_trades, _ = self.engine.handle_new_order(
            self._new_order("buy-t1", Side.BUY, OrderType.LIMIT, Decimal("5"), price=Decimal("101"), timestamp=3.0)
        )
        self.assertEqual(len(buy_trades), 2)
        self.assertEqual(buy_trades[0].trade_id, "BTC-USD-sell-m1-buy-t1-0")
        self.assertEqual(buy_trades[0].buy_order_id, "buy-t1")
        self.assertEqual(buy_trades[0].sell_order_id, "sell-m1")
        self.assertEqual(buy_trades[1].trade_id, "BTC-USD-sell-m2-buy-t1-1")
        self.assertEqual(buy_trades[1].buy_order_id, "buy-t1")
        self.assertEqual(buy_trades[1].sell_order_id, "sell-m2")

        # Case 2: SELL taker matching two resting BUY makers
        self.engine.handle_new_order(
            self._new_order("buy-m1", Side.BUY, OrderType.LIMIT, Decimal("2"), price=Decimal("105"), timestamp=4.0)
        )
        self.engine.handle_new_order(
            self._new_order("buy-m2", Side.BUY, OrderType.LIMIT, Decimal("4"), price=Decimal("104"), timestamp=5.0)
        )
        sell_trades, _ = self.engine.handle_new_order(
            self._new_order("sell-t1", Side.SELL, OrderType.LIMIT, Decimal("6"), price=Decimal("104"), timestamp=6.0)
        )
        self.assertEqual(len(sell_trades), 2)
        self.assertEqual(sell_trades[0].trade_id, "BTC-USD-buy-m1-sell-t1-0")
        self.assertEqual(sell_trades[0].buy_order_id, "buy-m1")
        self.assertEqual(sell_trades[0].sell_order_id, "sell-t1")
        self.assertEqual(sell_trades[1].trade_id, "BTC-USD-buy-m2-sell-t1-1")
        self.assertEqual(sell_trades[1].buy_order_id, "buy-m2")
        self.assertEqual(sell_trades[1].sell_order_id, "sell-t1")

    def test_multi_level_sweep_emits_taker_and_maker_updates(self):
        self.engine.handle_new_order(
            self._new_order("s1", Side.SELL, OrderType.LIMIT, Decimal("4"), price=Decimal("100"), timestamp=1.0)
        )
        self.engine.handle_new_order(
            self._new_order("s2", Side.SELL, OrderType.LIMIT, Decimal("6"), price=Decimal("101"), timestamp=2.0)
        )
        trades, updates = self.engine.handle_new_order(
            self._new_order("b1", Side.BUY, OrderType.LIMIT, Decimal("7"), price=Decimal("101"), timestamp=3.0)
        )
        self.assertEqual(len(trades), 2)
        self.assertEqual(len(updates), 3)

        taker, maker1, maker2 = updates
        self.assertEqual(taker.order_id, "b1")
        self.assertEqual(taker.status, "FILLED")
        self.assertEqual(taker.filled_quantity, Decimal("7"))
        self.assertEqual(taker.remaining_quantity, Decimal("0"))

        self.assertEqual(maker1.order_id, "s1")
        self.assertEqual(maker1.status, "FILLED")
        self.assertEqual(maker1.filled_quantity, Decimal("4"))
        self.assertEqual(maker1.remaining_quantity, Decimal("0"))

        self.assertEqual(maker2.order_id, "s2")
        self.assertEqual(maker2.status, "PARTIALLY_FILLED")
        self.assertEqual(maker2.filled_quantity, Decimal("3"))
        self.assertEqual(maker2.remaining_quantity, Decimal("3"))

        self.assertEqual(taker.timestamp, maker1.timestamp)
        self.assertEqual(taker.timestamp, maker2.timestamp)

    def test_maker_update_reflects_cumulative_fill_after_partial_entry(self):
        self.engine.handle_new_order(
            self._new_order("s1", Side.SELL, OrderType.LIMIT, Decimal("4"), price=Decimal("100"), timestamp=1.0)
        )
        _, entry_updates = self.engine.handle_new_order(
            self._new_order("b1", Side.BUY, OrderType.LIMIT, Decimal("10"), price=Decimal("100"), timestamp=2.0)
        )
        self.assertEqual(entry_updates[0].status, "PARTIALLY_FILLED")
        self.assertEqual(entry_updates[0].filled_quantity, Decimal("4"))
        self.assertEqual(entry_updates[0].remaining_quantity, Decimal("6"))

        _, updates_r1 = self.engine.handle_new_order(
            self._new_order("s2", Side.SELL, OrderType.LIMIT, Decimal("3"), price=Decimal("100"), timestamp=3.0)
        )
        self.assertEqual(updates_r1[1].order_id, "b1")
        self.assertEqual(updates_r1[1].status, "PARTIALLY_FILLED")
        self.assertEqual(updates_r1[1].filled_quantity, Decimal("7"))
        self.assertEqual(updates_r1[1].remaining_quantity, Decimal("3"))

        _, updates_r2 = self.engine.handle_new_order(
            self._new_order("s3", Side.SELL, OrderType.LIMIT, Decimal("3"), price=Decimal("100"), timestamp=4.0)
        )
        self.assertEqual(updates_r2[1].order_id, "b1")
        self.assertEqual(updates_r2[1].status, "FILLED")
        self.assertEqual(updates_r2[1].filled_quantity, Decimal("10"))
        self.assertEqual(updates_r2[1].remaining_quantity, Decimal("0"))


if __name__ == "__main__":
    unittest.main()
