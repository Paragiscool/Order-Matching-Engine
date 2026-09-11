"""
Locust load test for the ingestion API — this is how you get real numbers
for the CV bullets instead of guessing them.

Usage:
    pip install locust
    locust -f scripts/load_test.py --host http://localhost:8000

Then open http://localhost:8089, set your user count / spawn rate, and read
the requests/sec and latency percentiles off the Locust UI once the run
stabilizes. Report p50/p95/p99 from a run that's been steady for at least a
minute or two — the first few seconds of any run are noisy ramp-up, not a
real throughput number.
"""

import random

from locust import HttpUser, between, task

SYMBOLS = ["BTC-USD", "ETH-USD", "AAPL"]


class TraderUser(HttpUser):
    wait_time = between(0.05, 0.2)

    @task(8)
    def place_limit_order(self):
        symbol = random.choice(SYMBOLS)
        side = random.choice(["BUY", "SELL"])
        price = round(100 + random.uniform(-5, 5), 2)
        qty = round(random.uniform(0.1, 5), 4)
        self.client.post(
            "/orders",
            json={"symbol": symbol, "side": side, "order_type": "LIMIT", "price": price, "quantity": qty},
            name="/orders [LIMIT]",
        )

    @task(2)
    def place_market_order(self):
        symbol = random.choice(SYMBOLS)
        side = random.choice(["BUY", "SELL"])
        qty = round(random.uniform(0.1, 2), 4)
        self.client.post(
            "/orders",
            json={"symbol": symbol, "side": side, "order_type": "MARKET", "quantity": qty},
            name="/orders [MARKET]",
        )
