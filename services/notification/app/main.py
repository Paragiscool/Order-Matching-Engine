import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Optional

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import PlainTextResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

from app.config import settings
from app.ws_manager import ConnectionManager
from shared.events import OrderUpdateEvent, TradeEvent
from shared.serialization import loads_event

logging.basicConfig(
    level=settings.log_level,
    format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"notification","msg":"%(message)s"}',
)
logger = logging.getLogger("notification")

MESSAGES_BROADCAST = Counter("notification_messages_broadcast_total", "Messages fanned out to WS clients", ["symbol", "type"])
ACTIVE_CONNECTIONS = Gauge("notification_active_connections", "Currently connected WebSocket clients")

manager = ConnectionManager()
_consume_task: Optional[asyncio.Task] = None


async def consume_loop():
    consumer = AIOKafkaConsumer(
        "trades.executed",
        "orders.updates",
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id="notification-fanout",
        enable_auto_commit=True,
    )
    await consumer.start()
    logger.info("notification consume loop started")
    try:
        async for msg in consumer:
            if msg.topic == "trades.executed":
                event = loads_event(msg.value, TradeEvent)
                payload = {"type": "trade", "data": event.model_dump(mode="json")}
                MESSAGES_BROADCAST.labels(symbol=event.symbol, type="trade").inc()
            else:
                event = loads_event(msg.value, OrderUpdateEvent)
                payload = {"type": "order_update", "data": event.model_dump(mode="json")}
                MESSAGES_BROADCAST.labels(symbol=event.symbol, type="order_update").inc()
            await manager.broadcast(event.symbol, payload)
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _consume_task
    _consume_task = asyncio.create_task(consume_loop())
    yield
    if _consume_task:
        _consume_task.cancel()


app = FastAPI(title="Notification Service", lifespan=lifespan)
app.mount("/demo", StaticFiles(directory="app/static", html=True), name="demo")


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.websocket("/ws/{symbol}")
async def ws_endpoint(websocket: WebSocket, symbol: str):
    await manager.connect(symbol, websocket)
    ACTIVE_CONNECTIONS.inc()
    try:
        while True:
            # Clients don't need to send anything; this just keeps the
            # connection open and lets us detect disconnects promptly.
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect(symbol, websocket)
        ACTIVE_CONNECTIONS.dec()
