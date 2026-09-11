import logging
from typing import List, Optional

import asyncpg

from app.config import settings
from shared.events import OrderUpdateEvent, TradeEvent

logger = logging.getLogger("persistence.db")

_pool: Optional[asyncpg.Pool] = None


async def init_pool() -> asyncpg.Pool:
    global _pool
    _pool = await asyncpg.create_pool(settings.postgres_dsn, min_size=2, max_size=10)
    return _pool


async def close_pool() -> None:
    if _pool:
        await _pool.close()


async def insert_trade(event: TradeEvent) -> None:
    """
    ON CONFLICT DO NOTHING keyed on trade_id makes this write genuinely
    idempotent: if the same TradeEvent is redelivered (at-least-once
    consumption after a crash before offset commit), re-running this insert
    is a safe no-op rather than a duplicate row. This is the one place in the
    whole system where "idempotent" isn't just documented intent — it's
    enforced by the database itself.
    """
    async with _pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO trades (trade_id, symbol, buy_order_id, sell_order_id, price, quantity, executed_at)
            VALUES ($1, $2, $3, $4, $5, $6, to_timestamp($7))
            ON CONFLICT (trade_id) DO NOTHING
            """,
            event.trade_id,
            event.symbol,
            event.buy_order_id,
            event.sell_order_id,
            event.price,
            event.quantity,
            event.timestamp,
        )


async def upsert_order_status(event: OrderUpdateEvent) -> None:
    async with _pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO order_status (order_id, symbol, status, filled_quantity, remaining_quantity)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (order_id) DO UPDATE
            SET status = EXCLUDED.status,
                filled_quantity = EXCLUDED.filled_quantity,
                remaining_quantity = EXCLUDED.remaining_quantity,
                updated_at = now()
            """,
            event.order_id,
            event.symbol,
            event.status,
            event.filled_quantity,
            event.remaining_quantity,
        )


async def recent_trades(symbol: str, limit: int = 50) -> List[dict]:
    async with _pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT trade_id, price, quantity, executed_at
            FROM trades
            WHERE symbol = $1
            ORDER BY executed_at DESC
            LIMIT $2
            """,
            symbol,
            limit,
        )
        return [dict(r) for r in rows]
