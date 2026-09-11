import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from app.config import settings
from app.engine import SymbolEngine
from shared.events import CancelOrderEvent, NewOrderEvent
from shared.serialization import dumps_event, loads_event

logging.basicConfig(
    level=settings.log_level,
    format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"matching-engine","msg":"%(message)s"}',
)
logger = logging.getLogger("matching-engine")

TRADES_EXECUTED = Counter("matching_trades_executed_total", "Trades executed", ["symbol"])
ORDERS_PROCESSED = Counter("matching_orders_processed_total", "Orders processed", ["symbol", "event_type"])
PROCESSING_ERRORS = Counter("matching_processing_errors_total", "Messages that failed to process", ["topic"])

engine = SymbolEngine()
_consume_task: Optional[asyncio.Task] = None


async def consume_loop():
    consumer = AIOKafkaConsumer(
        "orders.incoming",
        "orders.cancel",
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id="matching-engine",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
    )
    await consumer.start()
    await producer.start()
    logger.info("matching engine consume loop started")
    try:
        async for msg in consumer:
            try:
                if msg.topic == "orders.incoming":
                    event = loads_event(msg.value, NewOrderEvent)
                    trades, updates = engine.handle_new_order(event)
                    symbol = event.symbol
                    ORDERS_PROCESSED.labels(symbol=symbol, event_type="new_order").inc()
                else:
                    event = loads_event(msg.value, CancelOrderEvent)
                    updates = engine.handle_cancel(event)
                    trades = []
                    symbol = event.symbol
                    ORDERS_PROCESSED.labels(symbol=symbol, event_type="cancel").inc()

                for t in trades:
                    await producer.send_and_wait("trades.executed", dumps_event(t), key=t.symbol)
                    TRADES_EXECUTED.labels(symbol=t.symbol).inc()
                for u in updates:
                    await producer.send_and_wait("orders.updates", dumps_event(u), key=u.symbol)

                # Commit only AFTER trades/updates are published. This narrows —
                # but does not eliminate — the at-least-once redelivery window.
                # See ARCHITECTURE.md "Known limitations" for the full trade-off.
                await consumer.commit()
            except Exception:
                PROCESSING_ERRORS.labels(topic=msg.topic).inc()
                logger.exception(
                    f"failed to process message at offset {msg.offset} on {msg.topic}; "
                    f"not committing, will be redelivered"
                )
    finally:
        await consumer.stop()
        await producer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _consume_task
    _consume_task = asyncio.create_task(consume_loop())
    yield
    if _consume_task:
        _consume_task.cancel()


app = FastAPI(title="Matching Engine", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)
