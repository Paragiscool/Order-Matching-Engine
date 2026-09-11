"""
Shared Kafka event schemas.

These are intentionally the ONLY thing services share as code — each service
still owns its own API models, config, and business logic. Sharing just the
wire contracts (not the domain logic) keeps the services independently
deployable while still giving everyone a single source of truth for what an
event on the wire looks like.

Note: Side/OrderType are defined again (independently) in
matching_engine/app/order_book.py. That's deliberate, not an oversight — the
matching engine's core domain logic has zero dependency on Pydantic or on
this shared package, which is what lets order_book.py be unit-tested with
nothing but the standard library. See ARCHITECTURE.md.
"""

from decimal import Decimal
from enum import Enum
from typing import Optional

from pydantic import BaseModel


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(str, Enum):
    LIMIT = "LIMIT"
    MARKET = "MARKET"


class NewOrderEvent(BaseModel):
    order_id: str
    symbol: str
    side: Side
    order_type: OrderType
    price: Optional[Decimal] = None
    quantity: Decimal
    client_id: Optional[str] = None
    timestamp: float


class CancelOrderEvent(BaseModel):
    order_id: str
    symbol: str
    timestamp: float


class TradeEvent(BaseModel):
    trade_id: str
    symbol: str
    buy_order_id: str
    sell_order_id: str
    price: Decimal
    quantity: Decimal
    timestamp: float


class OrderUpdateEvent(BaseModel):
    order_id: str
    symbol: str
    status: str  # OPEN | PARTIALLY_FILLED | FILLED | CANCELLED | CANCEL_REJECTED
    filled_quantity: Decimal
    remaining_quantity: Decimal
    timestamp: float
