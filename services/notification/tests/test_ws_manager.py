import json
import os
import sys
import unittest
from typing import List

_SERVICE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SERVICE_DIR not in sys.path:
    sys.path.insert(0, _SERVICE_DIR)

from app.ws_manager import ConnectionManager  # noqa: E402


class FakeWebSocket:
    def __init__(self, fail_on_send: bool = False):
        self.accepted = False
        self.sent: List[str] = []
        self.fail_on_send = fail_on_send

    async def accept(self):
        self.accepted = True

    async def send_text(self, message: str):
        if self.fail_on_send:
            raise RuntimeError("simulated websocket send failure")
        self.sent.append(message)


class TestConnectionManager(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.manager = ConnectionManager()

    async def test_broadcast_symbol_isolation(self):
        btc_ws1 = FakeWebSocket()
        btc_ws2 = FakeWebSocket()
        eth_ws = FakeWebSocket()

        await self.manager.connect("BTC-USD", btc_ws1)
        await self.manager.connect("BTC-USD", btc_ws2)
        await self.manager.connect("ETH-USD", eth_ws)

        self.assertTrue(btc_ws1.accepted)
        self.assertTrue(btc_ws2.accepted)
        self.assertTrue(eth_ws.accepted)
        self.assertEqual(self.manager.connection_count("BTC-USD"), 2)
        self.assertEqual(self.manager.connection_count("ETH-USD"), 1)

        payload = {"type": "trade", "data": {"symbol": "BTC-USD", "price": "65000.00", "quantity": "0.5"}}
        await self.manager.broadcast("BTC-USD", payload)

        expected = json.dumps(payload)
        self.assertEqual(btc_ws1.sent, [expected])
        self.assertEqual(btc_ws2.sent, [expected])
        self.assertEqual(eth_ws.sent, [])

    async def test_broadcast_faulty_client_isolated_and_removed(self):
        healthy_1 = FakeWebSocket()
        faulty = FakeWebSocket(fail_on_send=True)
        healthy_2 = FakeWebSocket()

        await self.manager.connect("BTC-USD", healthy_1)
        await self.manager.connect("BTC-USD", faulty)
        await self.manager.connect("BTC-USD", healthy_2)
        self.assertEqual(self.manager.connection_count("BTC-USD"), 3)

        payload = {"type": "order_update", "data": {"order_id": "o1", "status": "FILLED"}}
        with self.assertLogs("notification.ws_manager", level="WARNING"):
            await self.manager.broadcast("BTC-USD", payload)

        expected = json.dumps(payload)
        self.assertEqual(healthy_1.sent, [expected])
        self.assertEqual(healthy_2.sent, [expected])
        self.assertEqual(faulty.sent, [])
        self.assertEqual(self.manager.connection_count("BTC-USD"), 2)

        # Subsequent broadcast only hits remaining healthy sockets cleanly.
        await self.manager.broadcast("BTC-USD", {"type": "ping"})
        self.assertEqual(len(healthy_1.sent), 2)
        self.assertEqual(len(healthy_2.sent), 2)
        self.assertEqual(faulty.sent, [])

    async def test_disconnect_removes_socket_and_is_idempotent(self):
        ws1 = FakeWebSocket()
        ws2 = FakeWebSocket()

        await self.manager.connect("BTC-USD", ws1)
        await self.manager.connect("BTC-USD", ws2)
        self.assertEqual(self.manager.connection_count("BTC-USD"), 2)

        self.manager.disconnect("BTC-USD", ws1)
        self.assertEqual(self.manager.connection_count("BTC-USD"), 1)

        # Disconnecting again (or on an unknown symbol) should not raise.
        self.manager.disconnect("BTC-USD", ws1)
        self.manager.disconnect("UNKNOWN", ws1)
        self.assertEqual(self.manager.connection_count("BTC-USD"), 1)

        payload = {"type": "trade", "data": {"price": "100"}}
        await self.manager.broadcast("BTC-USD", payload)
        self.assertEqual(ws1.sent, [])
        self.assertEqual(ws2.sent, [json.dumps(payload)])


if __name__ == "__main__":
    unittest.main()
