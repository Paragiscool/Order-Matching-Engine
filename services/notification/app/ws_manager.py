import asyncio
import json
import logging
from collections import defaultdict
from typing import Dict, Set

from fastapi import WebSocket

logger = logging.getLogger("notification.ws_manager")


class ConnectionManager:
    """
    Tracks WebSocket connections per symbol and fans out messages to every
    subscriber of that symbol. A dead connection discovered mid-broadcast is
    dropped rather than allowed to block (or crash) the rest of the fan-out —
    asyncio.gather(..., return_exceptions=True) is what makes one bad socket
    non-fatal to everyone else's update.
    """

    def __init__(self):
        self._connections: Dict[str, Set[WebSocket]] = defaultdict(set)
        self._lock = asyncio.Lock()

    async def connect(self, symbol: str, ws: WebSocket):
        await ws.accept()
        async with self._lock:
            self._connections[symbol].add(ws)

    def disconnect(self, symbol: str, ws: WebSocket):
        self._connections[symbol].discard(ws)

    def connection_count(self, symbol: str) -> int:
        return len(self._connections.get(symbol, ()))

    async def broadcast(self, symbol: str, payload: dict):
        subscribers = list(self._connections.get(symbol, ()))
        if not subscribers:
            return
        message = json.dumps(payload)
        results = await asyncio.gather(
            *(ws.send_text(message) for ws in subscribers),
            return_exceptions=True,
        )
        for ws, result in zip(subscribers, results):
            if isinstance(result, Exception):
                logger.warning(f"dropping dead websocket for {symbol}: {result}")
                self.disconnect(symbol, ws)
