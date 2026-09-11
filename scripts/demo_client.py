"""
Quick manual smoke test: submits a handful of crossing orders for one symbol
and prints the resulting trade tape over WebSocket.

Usage (after `docker compose up`):
    pip install httpx websockets
    python scripts/demo_client.py --symbol BTC-USD
"""

import argparse
import asyncio
import json
import random

import httpx
import websockets


async def watch_trades(host: str, symbol: str, seconds: float):
    uri = f"ws://{host}:8002/ws/{symbol}"

    async def _consume():
        async with websockets.connect(uri) as ws:
            async for message in ws:
                payload = json.loads(message)
                print(f"[feed] {payload['type']}: {payload['data']}")

    try:
        await asyncio.wait_for(_consume(), timeout=seconds)
    except asyncio.TimeoutError:
        pass


async def submit_orders(host: str, symbol: str, count: int):
    async with httpx.AsyncClient() as client:
        for i in range(count):
            side = "BUY" if i % 2 == 0 else "SELL"
            price = round(100 + random.uniform(-2, 2), 2)
            qty = round(random.uniform(0.5, 5), 4)
            resp = await client.post(
                f"http://{host}:8000/orders",
                json={"symbol": symbol, "side": side, "order_type": "LIMIT", "price": price, "quantity": qty},
            )
            print(f"[submit] {side} {qty}@{price} -> {resp.status_code} {resp.json()}")
            await asyncio.sleep(0.2)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--symbol", default="BTC-USD")
    parser.add_argument("--count", type=int, default=20)
    args = parser.parse_args()

    watcher = asyncio.create_task(watch_trades(args.host, args.symbol, seconds=args.count * 0.3 + 3))
    await submit_orders(args.host, args.symbol, args.count)
    await watcher


if __name__ == "__main__":
    asyncio.run(main())
