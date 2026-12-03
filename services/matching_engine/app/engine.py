"""
Bridges Kafka wire events (shared.events, Pydantic) to the pure-domain
OrderBook (app.order_book, stdlib-only) and back. This is the one place that
knows about both worlds, so order_book.py itself never has to.
"""

import time
from decimal import Decimal
from typing import Dict, List, Tuple

from app.order_book import OrderBook, OrderBookError, Side as BookSide, OrderType as BookOrderType
from shared.events import NewOrderEvent, CancelOrderEvent, TradeEvent, OrderUpdateEvent


class SymbolEngine:
    """
    Owns exactly one OrderBook per symbol. This class (and therefore each
    OrderBook) is only ever driven by the single asyncio consume-loop task in
    main.py, which is what makes it safe for OrderBook to have no internal
    locking at all — see ARCHITECTURE.md's concurrency-model section.
    """

    def __init__(self):
        self._books: Dict[str, OrderBook] = {}

    def _book_for(self, symbol: str) -> OrderBook:
        if symbol not in self._books:
            self._books[symbol] = OrderBook(symbol)
        return self._books[symbol]

    def handle_new_order(self, event: NewOrderEvent) -> Tuple[List[TradeEvent], List[OrderUpdateEvent]]:
        book = self._book_for(event.symbol)
        try:
            result = book.submit(
                order_id=event.order_id,
                side=BookSide(event.side.value),
                order_type=BookOrderType(event.order_type.value),
                quantity=event.quantity,
                timestamp=event.timestamp,
                price=event.price,
            )
        except OrderBookError as exc:
            rejected = OrderUpdateEvent(
                order_id=event.order_id,
                symbol=event.symbol,
                status="REJECTED",
                filled_quantity=Decimal("0"),
                remaining_quantity=Decimal("0"),
                timestamp=time.time(),
            )
            return [], [rejected]

        now = time.time()
        trades = [
            TradeEvent(
                trade_id=f"{event.symbol}-{fill.maker_order_id}-{fill.taker_order_id}-{i}",
                symbol=event.symbol,
                price=fill.price,
                quantity=fill.quantity,
                buy_order_id=event.order_id if event.side.value == "BUY" else fill.maker_order_id,
                sell_order_id=fill.maker_order_id if event.side.value == "BUY" else event.order_id,
                timestamp=now,
            )
            for i, fill in enumerate(result.fills)
        ]

        filled_qty = sum((f.quantity for f in result.fills), Decimal("0"))
        remaining_qty = result.remaining_quantity
        if filled_qty == event.quantity:
            status = "FILLED"
        elif filled_qty > Decimal("0"):
            status = "PARTIALLY_FILLED"
        elif result.rested:
            status = "OPEN"
        else:
            status = "CANCELLED"

        updates = [
            OrderUpdateEvent(
                order_id=event.order_id,
                symbol=event.symbol,
                status=status,
                filled_quantity=filled_qty,
                remaining_quantity=remaining_qty,
                timestamp=now,
            )
        ]
        for fill in result.fills:
            updates.append(
                OrderUpdateEvent(
                    order_id=fill.maker_order_id,
                    symbol=event.symbol,
                    status="FILLED" if fill.maker_remaining_quantity == Decimal("0") else "PARTIALLY_FILLED",
                    filled_quantity=fill.maker_filled_quantity,
                    remaining_quantity=fill.maker_remaining_quantity,
                    timestamp=now,
                )
            )
        return trades, updates

    def handle_cancel(self, event: CancelOrderEvent) -> List[OrderUpdateEvent]:
        book = self._book_for(event.symbol)
        cancelled = book.cancel(event.order_id)
        status = "CANCELLED" if cancelled else "CANCEL_REJECTED"
        return [
            OrderUpdateEvent(
                order_id=event.order_id,
                symbol=event.symbol,
                status=status,
                filled_quantity=Decimal("0"),
                remaining_quantity=Decimal("0"),
                timestamp=time.time(),
            )
        ]
