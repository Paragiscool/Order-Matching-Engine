"""
Price-time priority order book for a single trading symbol.

Design notes (good interview material — see /docs/interview_talking_points.md
and ARCHITECTURE.md for the fuller discussion):

- Two sides: bids (buyers) and asks (sellers).
- Within one price level, resting orders are matched strictly FIFO — this is
  the "time priority" half of price-time priority.
- Across price levels, the BEST price always trades first: highest bid,
  lowest ask — this is the "price priority" half.
- A heap gives O(log n) access to the best price on each side. Heaps don't
  support cheap arbitrary deletion, so empty price levels are removed lazily:
  they're left in the heap and skipped (and popped) the next time they
  surface as the "top" while we're looking for the best price. This can
  leave a few harmless stale/duplicate price entries in the heap over time —
  see ARCHITECTURE.md "Known limitations" for why that's a deliberate,
  bounded trade-off rather than a bug.
- Concurrency: this class is intentionally NOT thread-safe / not async-safe
  on its own. It's designed to be owned by exactly one asyncio task per
  symbol (see engine.py + main.py), which is what makes the Kafka
  "partition by symbol" architecture correct: only one consumer ever touches
  a given symbol's book, so there is no race to guard against here.
"""

from __future__ import annotations

import heapq
import itertools
from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Deque, Dict, List, Optional, Tuple


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(str, Enum):
    LIMIT = "LIMIT"
    MARKET = "MARKET"


class OrderBookError(Exception):
    """Raised for invalid order-book operations (bad price/quantity, etc.)."""


@dataclass
class RestingOrder:
    order_id: str
    side: Side
    price: Decimal
    quantity: Decimal  # remaining, unfilled quantity
    original_quantity: Decimal  # initial quantity submitted to the book
    timestamp: float
    seq: int  # monotonically increasing tie-breaker (insertion order)


@dataclass
class Fill:
    """One match between the incoming (taker) order and a resting (maker) order."""

    maker_order_id: str
    taker_order_id: str
    price: Decimal  # always the resting maker order's price
    quantity: Decimal
    maker_side: Side
    maker_filled_quantity: Decimal = Decimal("0")
    maker_remaining_quantity: Decimal = Decimal("0")


@dataclass
class MatchResult:
    order_id: str
    fills: List[Fill] = field(default_factory=list)
    remaining_quantity: Decimal = Decimal("0")
    rested: bool = False  # True if remaining_quantity was added to the book


class OrderBook:
    def __init__(self, symbol: str):
        self.symbol = symbol
        # Bid heap stores NEGATED prices so Python's min-heap behaves like a
        # max-heap (we always want the highest bid first).
        self._bid_heap: List[Decimal] = []
        self._ask_heap: List[Decimal] = []
        self._bids: Dict[Decimal, Deque[RestingOrder]] = {}
        self._asks: Dict[Decimal, Deque[RestingOrder]] = {}
        self._index: Dict[str, Tuple[Side, Decimal]] = {}  # order_id -> (side, price)
        self._seq = itertools.count()

    # ---- price discovery -------------------------------------------------

    def best_bid(self) -> Optional[Decimal]:
        while self._bid_heap:
            price = -self._bid_heap[0]
            if self._bids.get(price):
                return price
            heapq.heappop(self._bid_heap)  # stale/empty level: lazy-delete and keep looking
        return None

    def best_ask(self) -> Optional[Decimal]:
        while self._ask_heap:
            price = self._ask_heap[0]
            if self._asks.get(price):
                return price
            heapq.heappop(self._ask_heap)
        return None

    def depth(self) -> Dict[str, List[Tuple[Decimal, Decimal]]]:
        """Aggregated (price, total_quantity) per level — feeds the WS book snapshot."""
        bids = sorted(
            ((p, sum(o.quantity for o in q)) for p, q in self._bids.items() if q),
            key=lambda x: -x[0],
        )
        asks = sorted(
            ((p, sum(o.quantity for o in q)) for p, q in self._asks.items() if q),
            key=lambda x: x[0],
        )
        return {"bids": bids, "asks": asks}

    # ---- order entry -------------------------------------------------

    def submit(
        self,
        order_id: str,
        side: Side,
        order_type: OrderType,
        quantity: Decimal,
        timestamp: float,
        price: Optional[Decimal] = None,
    ) -> MatchResult:
        if quantity <= 0:
            raise OrderBookError("quantity must be positive")
        if order_type is OrderType.LIMIT and (price is None or price <= 0):
            raise OrderBookError("limit orders require a positive price")

        fills: List[Fill] = []
        remaining = quantity
        opposite_best = self.best_ask if side is Side.BUY else self.best_bid

        while remaining > 0:
            level_price = opposite_best()
            if level_price is None:
                break
            if order_type is OrderType.LIMIT:
                crosses = level_price <= price if side is Side.BUY else level_price >= price
                if not crosses:
                    break
            remaining = self._consume_level(order_id, side, level_price, remaining, fills)

        rested = False
        if remaining > 0 and order_type is OrderType.LIMIT:
            self._rest(order_id, side, price, remaining, quantity, timestamp)
            rested = True
        # Market orders never rest: any unfilled remainder is dropped
        # (documented IOC — immediate-or-cancel — behaviour).

        return MatchResult(
            order_id=order_id,
            fills=fills,
            remaining_quantity=remaining if rested else Decimal("0"),
            rested=rested,
        )

    def _consume_level(
        self,
        taker_order_id: str,
        taker_side: Side,
        level_price: Decimal,
        remaining: Decimal,
        fills: List[Fill],
    ) -> Decimal:
        book = self._asks if taker_side is Side.BUY else self._bids
        queue = book[level_price]
        while remaining > 0 and queue:
            maker = queue[0]
            fill_qty = min(remaining, maker.quantity)
            maker.quantity -= fill_qty
            remaining -= fill_qty
            fills.append(
                Fill(
                    maker_order_id=maker.order_id,
                    taker_order_id=taker_order_id,
                    price=level_price,
                    quantity=fill_qty,
                    maker_side=maker.side,
                    maker_filled_quantity=maker.original_quantity - maker.quantity,
                    maker_remaining_quantity=maker.quantity,
                )
            )
            if maker.quantity == 0:
                queue.popleft()
                del self._index[maker.order_id]
        if not queue:
            del book[level_price]
        return remaining

    def _rest(
        self,
        order_id: str,
        side: Side,
        price: Decimal,
        quantity: Decimal,
        original_quantity: Decimal,
        timestamp: float,
    ):
        order = RestingOrder(order_id, side, price, quantity, original_quantity, timestamp, next(self._seq))
        book = self._bids if side is Side.BUY else self._asks
        heap = self._bid_heap if side is Side.BUY else self._ask_heap
        if price not in book:
            book[price] = deque()
            heapq.heappush(heap, -price if side is Side.BUY else price)
        book[price].append(order)
        self._index[order_id] = (side, price)

    # ---- cancellation -------------------------------------------------

    def cancel(self, order_id: str) -> bool:
        loc = self._index.get(order_id)
        if loc is None:
            return False
        side, price = loc
        book = self._bids if side is Side.BUY else self._asks
        queue = book.get(price)
        if not queue:
            return False
        for i, o in enumerate(queue):
            if o.order_id == order_id:
                del queue[i]
                del self._index[order_id]
                if not queue:
                    del book[price]
                return True
        return False
