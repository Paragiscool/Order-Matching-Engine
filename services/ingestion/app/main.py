import logging
import time
import uuid
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from app.config import settings
from app.models import CancelAck, NewOrderRequest, OrderAck
from app.producer import OrderProducer
from app.rate_limiter import TokenBucketRateLimiter

logging.basicConfig(
    level=settings.log_level,
    format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"ingestion","msg":"%(message)s"}',
)
logger = logging.getLogger("ingestion")

ORDERS_SUBMITTED = Counter("ingestion_orders_submitted_total", "Orders accepted", ["symbol", "side"])
ORDERS_REJECTED = Counter("ingestion_orders_rejected_total", "Orders rejected", ["reason"])
SUBMIT_LATENCY = Histogram("ingestion_submit_latency_seconds", "Time to validate + publish an order")

producer: Optional[OrderProducer] = None
limiter: Optional[TokenBucketRateLimiter] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer, limiter
    producer = OrderProducer(settings.kafka_bootstrap_servers)
    await producer.start()
    limiter = TokenBucketRateLimiter(
        settings.redis_url, rate=settings.rate_limit_per_sec, burst=settings.rate_limit_burst
    )
    await limiter.start()
    logger.info("ingestion service started")
    yield
    await producer.stop()
    await limiter.stop()
    logger.info("ingestion service stopped")


app = FastAPI(title="Order Ingestion Service", lifespan=lifespan)

# Permissive CORS so the browser demo page (served by the notification
# service on a different port) can POST orders directly. Lock this down to
# specific origins before this ever sees real traffic.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/orders", response_model=OrderAck, status_code=202)
async def submit_order(req: NewOrderRequest, request: Request):
    client_id = req.client_id or (request.client.host if request.client else "unknown")

    allowed = await limiter.allow(client_id)
    if not allowed:
        ORDERS_REJECTED.labels(reason="rate_limited").inc()
        raise HTTPException(status_code=429, detail="rate limit exceeded, retry shortly")

    if req.symbol not in settings.symbols:
        ORDERS_REJECTED.labels(reason="unknown_symbol").inc()
        raise HTTPException(status_code=400, detail=f"unsupported symbol: {req.symbol}")

    if req.order_type == "LIMIT" and req.price is None:
        ORDERS_REJECTED.labels(reason="missing_price").inc()
        raise HTTPException(status_code=400, detail="limit orders require a price")

    order_id = str(uuid.uuid4())
    with SUBMIT_LATENCY.time():
        await producer.publish_new_order(
            order_id=order_id,
            symbol=req.symbol,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            quantity=req.quantity,
            client_id=client_id,
            timestamp=time.time(),
        )
    ORDERS_SUBMITTED.labels(symbol=req.symbol, side=req.side).inc()
    logger.info(f"accepted order {order_id} {req.symbol} {req.side} qty={req.quantity}")
    return OrderAck(order_id=order_id, status="ACCEPTED")


@app.delete("/orders/{order_id}", response_model=CancelAck, status_code=202)
async def cancel_order(order_id: str, symbol: str):
    if symbol not in settings.symbols:
        raise HTTPException(status_code=400, detail=f"unsupported symbol: {symbol}")
    await producer.publish_cancel(order_id=order_id, symbol=symbol, timestamp=time.time())
    return CancelAck(order_id=order_id, status="CANCEL_REQUESTED")
