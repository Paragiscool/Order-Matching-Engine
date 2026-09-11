# Architecture

## System overview

```mermaid
graph LR
    Client[Client / demo page] -->|POST /orders| Ingestion[Ingestion Service]
    Ingestion -->|rate limit check| Redis[(Redis)]
    Ingestion -->|publish, key=symbol| K1[(orders.incoming)]
    K1 --> ME[Matching Engine]
    ME -->|publish| K2[(trades.executed)]
    ME -->|publish| K3[(orders.updates)]
    K2 --> Notif[Notification Service]
    K3 --> Notif
    K2 --> Persist[Persistence Service]
    K3 --> Persist
    Notif -->|WebSocket fan-out| Client
    Persist --> PG[(PostgreSQL)]
```

Four independently deployable services, connected only through Kafka topics
(via Redpanda) — no service calls another service's HTTP API directly. That's
deliberate: it means you can restart, redeploy, or scale any one of them
without the others needing to know.

## Why partition by symbol?

Kafka guarantees ordering *within* a partition, not across partitions. By
using `symbol` as the producer key (see `services/ingestion/app/producer.py`),
every order and cancel for `BTC-USD` always lands on the same partition, and
therefore is always processed by the same consumer in the exact order it was
sent. That's what lets `OrderBook` (in
`services/matching_engine/app/order_book.py`) have **zero internal locking** —
it's only ever touched by one asyncio task at a time. This is the same idea
behind the LMAX Disruptor pattern: instead of synchronizing access to shared
state, you eliminate the sharing by giving each unit of work (here, a symbol)
exactly one owner.

The trade-off: all of `BTC-USD`'s throughput is bounded by a single
partition's single consumer. If one symbol gets disproportionately busy, you
scale by adding more partitions for that topic (and rebalancing which
consumer owns which partition) — not by adding more matching-engine
replicas naively, since two replicas both touching the same symbol's book
would reintroduce the exact race condition this design avoids.

## Order book design

- **Price priority, then time priority.** Two price heaps (bids as a
  max-heap via negation, asks as a min-heap) give O(log n) access to the
  best price on each side. Within one price level, a `deque` gives O(1)
  FIFO matching.
- **Lazy deletion.** Heaps don't support cheap arbitrary removal, so an
  emptied price level is left in the heap and skipped (and popped) the next
  time it surfaces as the candidate "best price." This can leave a few
  stale, harmless duplicate price entries in the heap if a price level
  empties and re-fills repeatedly — bounded by total order volume, and a
  legitimate thing to bring up if an interviewer asks "how would you
  improve this."
- **Decimal, not float, throughout.** Money values use `decimal.Decimal`.
  `shared/serialization.py` uses `parse_float=Decimal` on the way in and
  Pydantic's `model_dump_json()` on the way out specifically to avoid a
  float round-trip anywhere in the pipeline.

## Idempotency — what's actually guaranteed vs. what isn't

This is the single most important section to actually understand before an
interview, because the honest answer is "it's mixed," and being able to
explain *why* it's mixed is worth more than claiming perfect correctness.

**Persistence service: genuinely idempotent.** Both writes
(`insert_trade`, `upsert_order_status`) use `ON CONFLICT` clauses keyed on a
natural ID. If the same Kafka message is redelivered — because the process
crashed after processing but before committing its offset — replaying the
write is a safe no-op or a safe re-upsert. At-least-once delivery +
idempotent writes = effectively-once behavior, for real.

**Matching engine: NOT yet idempotent, by design (for now).** The consume
loop processes a message, publishes resulting trades/updates, and *then*
commits the offset. If the process crashes after publishing but before
committing, the same `NewOrderEvent` will be redelivered and
`OrderBook.submit()` will run again — which would match it a second time
and double-count the trade. This v1 does not solve that. A production fix
would do one of:
1. Track processed `order_id`s in a bounded, time-windowed dedup set before
   calling `submit()`.
2. Use Kafka transactions (producer + consumer offset commit as one atomic
   unit) for exactly-once semantics between "consume orders.incoming" and
   "produce trades.executed".
3. Periodically snapshot book state (e.g. to Redis or Postgres) so that
   crash recovery replays from the last snapshot instead of from the
   beginning of the topic — which also solves the separate problem that an
   in-memory-only book is lost entirely on restart.

None of this is implemented here on purpose — it's flagged as the natural
"if I had more time" answer, which is a stronger interview position than
quietly shipping something that claims more correctness than it has.

## Concurrency model, summarized

| Component | Concurrency approach |
|---|---|
| Ingestion | Stateless, horizontally scalable behind a load balancer; correctness comes from the Redis Lua script, not from anything in-process |
| Matching engine | Single-threaded per symbol via Kafka partitioning; no locks needed because there's no sharing |
| Notification | Stateless fan-out; `asyncio.gather(..., return_exceptions=True)` isolates one dead socket from the rest |
| Persistence | Stateless consumer; correctness comes from idempotent SQL, not from anything in-process |

## Known limitations (see also PLAN.md's scope guardrails)

- No book-state snapshotting → full topic replay needed to rebuild state after a crash, and even that would re-emit historical trades (see idempotency section above).
- No native table partitioning on `trades` — indexed but not partitioned; fine at this scale, a real limitation at real scale.
- No authentication/authorization anywhere — every endpoint is open. Fine for a portfolio demo, would be a hard blocker for anything real.
- This `docker-compose.yml` was written and syntax-checked without a live Docker daemon (sandboxed dev environment). Treat first boot as a debugging pass, especially the Redpanda command flags.
