# Interview Talking Points

Three system-design questions this project naturally opens up, with the
direction a strong answer takes — grounded in what's actually in this repo,
not generic textbook answers.

## 1. "How do you scale matching across symbols without races or lock contention?"

Partition-per-symbol on the Kafka topics (`orders.incoming`, `orders.cancel`),
one consumer per partition, one `OrderBook` per symbol owned exclusively by
that consumer's asyncio task. No shared mutable state between symbols, so no
locks needed at all — see `ARCHITECTURE.md`'s "Why partition by symbol?"
section. Follow-up you should be ready for: "what if one symbol gets way
busier than the others?" → answer: add partitions for that topic and let a
new consumer pick up the extra partition; a single symbol's ceiling is still
bounded by one consumer, which is a real limit worth naming rather than
hand-waving past.

## 2. "How do you guarantee settlement if the persistence service crashes mid-write?"

Idempotent upserts keyed on natural IDs (`trade_id`, `order_id`) via
`ON CONFLICT`, combined with committing the Kafka offset only after the
write succeeds. Redelivery on crash-recovery is a safe no-op. Be ready to
contrast this with the matching engine's *lack* of the same guarantee (see
ARCHITECTURE.md's idempotency section) — the fact that you can articulate
*why* one service has it and the other doesn't yet is a stronger answer than
claiming the whole system is exactly-once.

## 3. "How would you handle a 100x order-volume spike during a market event?"

Layered: (1) the Redis-backed token bucket in ingestion sheds excess load at
the edge before it ever reaches Kafka; (2) ingestion itself is stateless and
horizontally scalable behind a load balancer; (3) the matching engine's
ceiling is partition count, so genuine sustained overload on one symbol
means adding partitions, not just adding replicas; (4) consumers with
`enable_auto_commit=False` naturally apply backpressure — a slow consumer
just falls behind in the topic rather than dropping messages.

## Bonus: questions about what's deliberately *not* built

Interviewers who've read a README this detailed will sometimes probe the
"known limitations" section directly — that's a good sign, not a trap.
Be ready to talk through:
- Why book-state snapshotting matters for crash recovery, and roughly how
  you'd add it (periodic snapshot to Redis/Postgres + replay-from-snapshot).
- Why `ON CONFLICT` idempotency in Postgres was "free" but the equivalent
  guarantee in the matching engine isn't — the difference between a
  stateless idempotent side-effect (a DB write) and a stateful one that
  changes future behavior (a trade that shifts the book).
- What you'd cut first if you had one more week vs. one more month.
