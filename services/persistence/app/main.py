import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Optional

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from app import db
from app.config import settings
from shared.events import OrderUpdateEvent, TradeEvent
from shared.serialization import loads_event

logging.basicConfig(
    level=settings.log_level,
    format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"persistence","msg":"%(message)s"}',
)
logger = logging.getLogger("persistence")

TRADES_PERSISTED = Counter("persistence_trades_written_total", "Trades written to Postgres", ["symbol"])
UPDATES_PERSISTED = Counter("persistence_order_updates_written_total", "Order status rows upserted", ["symbol"])
PERSISTENCE_ERRORS = Counter("persistence_errors_total", "Messages that failed to persist", ["topic"])

_consume_task: Optional[asyncio.Task] = None


async def consume_loop():
    consumer = AIOKafkaConsumer(
        "trades.executed",
        "orders.updates",
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id="persistence-writer",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    logger.info("persistence consume loop started")
    try:
        async for msg in consumer:
            try:
                if msg.topic == "trades.executed":
                    event = loads_event(msg.value, TradeEvent)
                    await db.insert_trade(event)
                    TRADES_PERSISTED.labels(symbol=event.symbol).inc()
                else:
                    event = loads_event(msg.value, OrderUpdateEvent)
                    await db.upsert_order_status(event)
                    UPDATES_PERSISTED.labels(symbol=event.symbol).inc()
                # Both writes above are idempotent (ON CONFLICT ...), so
                # unlike the matching engine, at-least-once redelivery here
                # is genuinely safe to retry, not just "usually fine".
                await consumer.commit()
            except Exception:
                PERSISTENCE_ERRORS.labels(topic=msg.topic).inc()
                logger.exception(f"failed to persist message at offset {msg.offset} on {msg.topic}")
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _consume_task
    await db.init_pool()
    _consume_task = asyncio.create_task(consume_loop())
    yield
    if _consume_task:
        _consume_task.cancel()
    await db.close_pool()


app = FastAPI(title="Persistence Service", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/trades/{symbol}")
async def get_trades(symbol: str, limit: int = 50):
    return await db.recent_trades(symbol, limit)
