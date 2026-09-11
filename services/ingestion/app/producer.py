from decimal import Decimal
from typing import Optional

from aiokafka import AIOKafkaProducer

from shared.events import CancelOrderEvent, NewOrderEvent, OrderType, Side
from shared.serialization import dumps_event


class OrderProducer:
    """
    Publishes order events keyed by symbol. Kafka's default partitioner
    hashes the key, so every event for a given symbol always lands on the
    same partition — which is what guarantees the matching engine's single
    consumer-per-partition can process a symbol's orders strictly in the
    order they arrived, with no cross-order races.
    """

    def __init__(self, bootstrap_servers: str):
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda k: k.encode("utf-8"),
        )

    async def start(self):
        await self._producer.start()

    async def stop(self):
        await self._producer.stop()

    async def publish_new_order(
        self,
        order_id: str,
        symbol: str,
        side: Side,
        order_type: OrderType,
        price: Optional[Decimal],
        quantity: Decimal,
        client_id: Optional[str],
        timestamp: float,
    ):
        event = NewOrderEvent(
            order_id=order_id,
            symbol=symbol,
            side=side,
            order_type=order_type,
            price=price,
            quantity=quantity,
            client_id=client_id,
            timestamp=timestamp,
        )
        await self._producer.send_and_wait("orders.incoming", dumps_event(event), key=symbol)

    async def publish_cancel(self, order_id: str, symbol: str, timestamp: float):
        event = CancelOrderEvent(order_id=order_id, symbol=symbol, timestamp=timestamp)
        await self._producer.send_and_wait("orders.cancel", dumps_event(event), key=symbol)
