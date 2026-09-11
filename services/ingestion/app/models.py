from decimal import Decimal
from typing import Optional

from pydantic import BaseModel, field_validator

from shared.events import OrderType, Side


class NewOrderRequest(BaseModel):
    symbol: str
    side: Side
    order_type: OrderType = OrderType.LIMIT
    price: Optional[Decimal] = None
    quantity: Decimal
    client_id: Optional[str] = None

    @field_validator("quantity")
    @classmethod
    def quantity_positive(cls, v: Decimal) -> Decimal:
        if v <= 0:
            raise ValueError("quantity must be positive")
        return v

    @field_validator("price")
    @classmethod
    def price_positive_if_set(cls, v: Optional[Decimal]) -> Optional[Decimal]:
        if v is not None and v <= 0:
            raise ValueError("price must be positive")
        return v


class OrderAck(BaseModel):
    order_id: str
    status: str


class CancelAck(BaseModel):
    order_id: str
    status: str
