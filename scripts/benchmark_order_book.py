"""
Reproducible in-memory micro-benchmark for the pure-stdlib OrderBook.

Usage:
    python scripts/benchmark_order_book.py
"""

import os
import platform
import random
import sys
import time
from decimal import Decimal
from typing import Dict, List

_ME_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "services", "matching_engine"))
if _ME_DIR not in sys.path:
    sys.path.insert(0, _ME_DIR)

from app.order_book import OrderBook, OrderType, Side  # noqa: E402

WARMUP_ORDERS = 1_000
NUM_OPS = 50_000
SEED = 42

# Precomputed Decimal ticks around 100.00 to avoid string parsing inside the benchmark.
BUY_WARMUP_PRICES = tuple(Decimal("95.00") + Decimal("0.05") * i for i in range(100))   # 95.00..99.95
SELL_WARMUP_PRICES = tuple(Decimal("100.05") + Decimal("0.05") * i for i in range(100)) # 100.05..105.00
BUY_LIMIT_PRICES = tuple(Decimal("97.50") + Decimal("0.05") * i for i in range(61))     # 97.50..100.50
SELL_LIMIT_PRICES = tuple(Decimal("99.50") + Decimal("0.05") * i for i in range(61))    # 99.50..102.50
QUANTITIES = tuple(Decimal("0.1") * i for i in range(1, 51))                            # 0.1..5.0


class _RestingTracker:
    """O(1) insert/remove/random-pick tracker for active resting order IDs."""

    def __init__(self) -> None:
        self._ids: List[str] = []
        self._pos: Dict[str, int] = {}

    def add(self, order_id: str) -> None:
        self._pos[order_id] = len(self._ids)
        self._ids.append(order_id)

    def remove(self, order_id: str) -> None:
        idx = self._pos.pop(order_id, None)
        if idx is None:
            return
        last = self._ids.pop()
        if idx < len(self._ids):
            self._ids[idx] = last
            self._pos[last] = idx

    def pick(self, rng: random.Random) -> str:
        return self._ids[rng.randrange(len(self._ids))]

    def __len__(self) -> int:
        return len(self._ids)


def _percentile_us(sorted_ns: List[int], pct: float) -> float:
    idx = min(len(sorted_ns) - 1, int((pct / 100.0) * len(sorted_ns)))
    return sorted_ns[idx] / 1_000.0


def main() -> None:
    rng = random.Random(SEED)
    book = OrderBook("BTC-USD")
    resting = _RestingTracker()

    # Warm up with 1,000 non-crossing resting limit orders around 100.00.
    for i in range(WARMUP_ORDERS):
        oid = f"w-{i}"
        if i % 2 == 0:
            side = Side.BUY
            price = rng.choice(BUY_WARMUP_PRICES)
        else:
            side = Side.SELL
            price = rng.choice(SELL_WARMUP_PRICES)
        qty = rng.choice(QUANTITIES)
        res = book.submit(oid, side, OrderType.LIMIT, qty, float(i), price=price)
        if res.rested:
            resting.add(oid)

    latencies_ns: List[int] = []
    latencies_ns_append = latencies_ns.append
    total_trades = 0
    counts = {"LIMIT": 0, "MARKET": 0, "CANCEL": 0}

    for i in range(NUM_OPS):
        roll = rng.random()
        if roll >= 0.90 and len(resting) > 0:
            target_id = resting.pick(rng)
            t0 = time.perf_counter_ns()
            cancelled = book.cancel(target_id)
            t1 = time.perf_counter_ns()
            if cancelled:
                resting.remove(target_id)
            counts["CANCEL"] += 1
        elif roll >= 0.75:
            oid = f"m-{i}"
            side = Side.BUY if rng.random() < 0.5 else Side.SELL
            qty = rng.choice(QUANTITIES)
            t0 = time.perf_counter_ns()
            res = book.submit(oid, side, OrderType.MARKET, qty, float(WARMUP_ORDERS + i))
            t1 = time.perf_counter_ns()
            total_trades += len(res.fills)
            for fill in res.fills:
                if fill.maker_remaining_quantity == 0:
                    resting.remove(fill.maker_order_id)
            counts["MARKET"] += 1
        else:
            oid = f"l-{i}"
            side = Side.BUY if rng.random() < 0.5 else Side.SELL
            price = rng.choice(BUY_LIMIT_PRICES if side is Side.BUY else SELL_LIMIT_PRICES)
            qty = rng.choice(QUANTITIES)
            t0 = time.perf_counter_ns()
            res = book.submit(oid, side, OrderType.LIMIT, qty, float(WARMUP_ORDERS + i), price=price)
            t1 = time.perf_counter_ns()
            total_trades += len(res.fills)
            for fill in res.fills:
                if fill.maker_remaining_quantity == 0:
                    resting.remove(fill.maker_order_id)
            if res.rested:
                resting.add(oid)
            counts["LIMIT"] += 1

        latencies_ns_append(t1 - t0)

    total_book_ns = sum(latencies_ns)
    sorted_ns = sorted(latencies_ns)
    throughput = NUM_OPS / (total_book_ns / 1_000_000_000.0)
    cpu_desc = platform.processor() or platform.machine()

    print(f"Python       : {platform.python_version()}")
    print(f"OS / CPU     : {platform.platform()} | {cpu_desc} ({os.cpu_count()} logical cores)")
    print(f"Warmup       : {WARMUP_ORDERS:,} resting limit orders around 100.00")
    print(
        f"Operations   : {NUM_OPS:,} total "
        f"(LIMIT={counts['LIMIT']:,}, MARKET={counts['MARKET']:,}, CANCEL={counts['CANCEL']:,})"
    )
    print(f"Trades Match : {total_trades:,} fills ({len(resting):,} resting orders remaining)")
    print(f"Book Time    : {total_book_ns / 1_000_000.0:.2f} ms")
    print(f"Throughput   : {throughput:,.0f} ops/sec")
    print("Latency (us):")
    print(f"  p50        : {_percentile_us(sorted_ns, 50.0):.2f} \u00b5s")
    print(f"  p95        : {_percentile_us(sorted_ns, 95.0):.2f} \u00b5s")
    print(f"  p99        : {_percentile_us(sorted_ns, 99.0):.2f} \u00b5s")
    print(f"  p99.9      : {_percentile_us(sorted_ns, 99.9):.2f} \u00b5s")


if __name__ == "__main__":
    main()
