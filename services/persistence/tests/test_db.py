import os
import sys
import types
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, List, Tuple
from unittest.mock import patch

_SERVICE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
for _path in (_SERVICE_DIR, _REPO_ROOT):
    if _path not in sys.path:
        sys.path.insert(0, _path)

try:
    import asyncpg  # noqa: F401
except ImportError:
    # Allow unit tests to run without asyncpg installed while keeping real
    # imports intact in environments with persistence requirements installed.
    _asyncpg_stub = types.ModuleType("asyncpg")
    _asyncpg_stub.Pool = object
    sys.modules["asyncpg"] = _asyncpg_stub

from app import db  # noqa: E402
from shared.events import OrderUpdateEvent, TradeEvent  # noqa: E402


class FakeConnection:
    def __init__(self, fetch_rows: List[Any] = None):
        self.executed: List[Tuple[str, Tuple[Any, ...]]] = []
        self.fetched: List[Tuple[str, Tuple[Any, ...]]] = []
        self._fetch_rows = fetch_rows or []

    async def execute(self, query: str, *args: Any) -> None:
        self.executed.append((query, args))

    async def fetch(self, query: str, *args: Any) -> List[Any]:
        self.fetched.append((query, args))
        return self._fetch_rows


class _AcquireContext:
    def __init__(self, conn: FakeConnection):
        self._conn = conn

    async def __aenter__(self) -> FakeConnection:
        return self._conn

    async def __aexit__(self, exc_type, exc, tb) -> bool:
        return False


class FakePool:
    def __init__(self, conn: FakeConnection):
        self._conn = conn

    def acquire(self) -> _AcquireContext:
        return _AcquireContext(self._conn)


class TestPersistenceDb(unittest.IsolatedAsyncioTestCase):
    async def test_insert_trade_idempotent_sql_and_decimal_params(self):
        conn = FakeConnection()
        event = TradeEvent(
            trade_id="BTC-USD-s1-b1-0",
            symbol="BTC-USD",
            buy_order_id="b1",
            sell_order_id="s1",
            price=Decimal("65420.50"),
            quantity=Decimal("0.7500"),
            timestamp=1726041235.125,
        )

        with patch.object(db, "_pool", FakePool(conn)):
            await db.insert_trade(event)

        self.assertEqual(len(conn.executed), 1)
        query, args = conn.executed[0]
        normalized_sql = " ".join(query.split())
        self.assertIn("ON CONFLICT (trade_id) DO NOTHING", normalized_sql)
        self.assertEqual(
            args,
            (
                "BTC-USD-s1-b1-0",
                "BTC-USD",
                "b1",
                "s1",
                Decimal("65420.50"),
                Decimal("0.7500"),
                1726041235.125,
            ),
        )
        self.assertIsInstance(args[4], Decimal)
        self.assertIsInstance(args[5], Decimal)

    async def test_upsert_order_status_sql_and_decimal_params(self):
        conn = FakeConnection()
        event = OrderUpdateEvent(
            order_id="ord-1",
            symbol="ETH-USD",
            status="PARTIALLY_FILLED",
            filled_quantity=Decimal("1.2500"),
            remaining_quantity=Decimal("3.7500"),
            timestamp=1726041236.0,
        )

        with patch.object(db, "_pool", FakePool(conn)):
            await db.upsert_order_status(event)

        self.assertEqual(len(conn.executed), 1)
        query, args = conn.executed[0]
        normalized_sql = " ".join(query.split())
        self.assertIn("ON CONFLICT (order_id) DO UPDATE", normalized_sql)
        self.assertEqual(
            args,
            (
                "ord-1",
                "ETH-USD",
                "PARTIALLY_FILLED",
                Decimal("1.2500"),
                Decimal("3.7500"),
            ),
        )
        self.assertIsInstance(args[3], Decimal)
        self.assertIsInstance(args[4], Decimal)

    async def test_recent_trades_orders_desc_and_serializes_rows(self):
        ts_new = datetime(2026, 9, 11, 8, 1, 0, tzinfo=timezone.utc)
        ts_old = datetime(2026, 9, 11, 8, 0, 0, tzinfo=timezone.utc)
        mock_rows = [
            [
                ("trade_id", "BTC-USD-s2-b2-0"),
                ("price", Decimal("65500.00")),
                ("quantity", Decimal("0.25")),
                ("executed_at", ts_new),
            ],
            [
                ("trade_id", "BTC-USD-s1-b1-0"),
                ("price", Decimal("65420.50")),
                ("quantity", Decimal("0.50")),
                ("executed_at", ts_old),
            ],
        ]
        conn = FakeConnection(fetch_rows=mock_rows)

        with patch.object(db, "_pool", FakePool(conn)):
            rows = await db.recent_trades("BTC-USD", limit=25)

        self.assertEqual(len(conn.fetched), 1)
        query, args = conn.fetched[0]
        normalized_sql = " ".join(query.split())
        self.assertIn("ORDER BY executed_at DESC", normalized_sql)
        self.assertIn("LIMIT $2", normalized_sql)
        self.assertEqual(args, ("BTC-USD", 25))
        self.assertEqual(
            rows,
            [
                {
                    "trade_id": "BTC-USD-s2-b2-0",
                    "price": Decimal("65500.00"),
                    "quantity": Decimal("0.25"),
                    "executed_at": ts_new,
                },
                {
                    "trade_id": "BTC-USD-s1-b1-0",
                    "price": Decimal("65420.50"),
                    "quantity": Decimal("0.50"),
                    "executed_at": ts_old,
                },
            ],
        )


if __name__ == "__main__":
    unittest.main()
