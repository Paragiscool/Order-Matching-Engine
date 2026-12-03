# ⚡ High-Performance Distributed Order Matching Engine

[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.111+-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Apache Kafka](https://img.shields.io/badge/Redpanda%20%2F%20Kafka-v24.1-FD4F00?style=for-the-badge&logo=apachekafka&logoColor=white)](https://redpanda.com/)
[![Redis](https://img.shields.io/badge/Redis-7--Alpine-DC382D?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16--Alpine-336791?style=for-the-badge&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Docker](https://img.shields.io/badge/Docker%20Compose-v3.9-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![Prometheus](https://img.shields.io/badge/Prometheus-v2.52-E6522C?style=for-the-badge&logo=prometheus&logoColor=white)](https://prometheus.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://opensource.org/licenses/MIT)

An enterprise-grade, low-latency, event-driven trading infrastructure engine. Built to ingest live limit and market orders, match them via **Price-Time Priority (FIFO)** across isolated symbols, and broadcast execution updates in real time via WebSockets and persistent audit trails.

Designed around the **LMAX Disruptor concurrency philosophy**: eliminates multi-threaded locking by isolating order books per symbol via Kafka partitions.

---

## 📑 Table of Contents

- [Key Architecture Highlights](#-key-architecture-highlights)
- [System Architecture Flowchart](#-system-architecture-flowchart)
- [Order Book Internals & Data Structures](#-order-book-internals--data-structures)
- [Order Execution Sequence Flow](#-order-execution-sequence-flow)
- [Order Lifecycle State Machine](#-order-lifecycle-state-machine)
- [Concurrency & Partitioning Strategy](#-concurrency--partitioning-strategy)
- [Performance & Latency Characteristics](#-performance--latency-characteristics)
- [Microservices Breakdown](#-microservices-breakdown)
- [Quickstart Guide](#-quickstart-guide)
- [Live Trading Terminal Demo](#-live-trading-terminal-demo)
- [API Reference](#-api-reference)
- [Testing & Quality Assurance](#-testing--quality-assurance)
- [Idempotency & Resilience Model](#-idempotency--resilience-model)
- [Roadmap & Enhancements](#-roadmap--enhancements)

---

## 🚀 Key Architecture Highlights

- **Zero-Lock Matching Engine**: In-memory price-time priority order book utilizing dual heaps (`O(log n)` best price discovery) and FIFO double-ended queues (`O(1)` match execution). Partitioned single-consumer architecture guarantees thread safety without mutex locks.
- **Strict Decimal Precision**: Full monetary precision using Python's `decimal.Decimal` throughout the pipeline to eliminate IEEE-754 floating-point rounding inaccuracies.
- **Token Bucket Rate Limiting**: Distributed edge rate limiting running atomized Lua scripts on Redis to protect against bursts and DDoS attacks.
- **Event-Driven Microservices**: Clean separation of concerns with 4 decoupled services communicating exclusively over asynchronous Kafka topics.
- **Idempotent Persistence**: Relational audit trails with PostgreSQL using `ON CONFLICT` deduplication keys ensuring exactly-once persistence semantics even under network retries.
- **Real-Time WebSocket Tape**: High-efficiency WebSocket fan-out broadcasting trade executions and private order fill updates to connected traders.

---

## 🏗 System Architecture Flowchart

The system is organized into decoupled microservices connected via Redpanda (Kafka-API compatible event log) and backing databases:

```mermaid
flowchart TD
    subgraph Clients["Trader & Client Tier"]
        UI["Live Web Trading Terminal (:8002/demo/)"]
        REST_CLI["REST API Clients / Algorithmic Bots"]
        WS_CLIENT["WebSocket Subscribers (:8002/ws/{symbol})"]
    end

    subgraph Edge["Ingestion Tier (:8000)"]
        ING["Ingestion Service (FastAPI)"]
        REDIS[("Redis 7<br/>Token Bucket Rate Limiter")]
    end

    subgraph MessageBus["Event Log (Redpanda / Kafka :9092)"]
        TOPIC_IN["Topic: orders.incoming<br/>(Keyed by Symbol)"]
        TOPIC_TRADES["Topic: trades.executed"]
        TOPIC_UPDATES["Topic: orders.updates"]
    end

    subgraph Core["Matching Engine Tier"]
        ME["Matching Engine Worker<br/>(AsyncIO Stream Consumer)"]
        OB_BTC["OrderBook: BTC-USD<br/>(Bids Heap / Asks Heap / Deques)"]
        OB_ETH["OrderBook: ETH-USD<br/>(Bids Heap / Asks Heap / Deques)"]
        OB_AAPL["OrderBook: AAPL<br/>(Bids Heap / Asks Heap / Deques)"]
    end

    subgraph Downstream["Persistence & Broadcast Tier"]
        PERSIST["Persistence Service (:8003)<br/>(Async Consumer)"]
        NOTIF["Notification Service (:8002)<br/>(WebSocket Fan-out)"]
        PG[("PostgreSQL 16<br/>(Trades & Order History)")]
        PROM[("Prometheus (:9090)<br/>(Telemetry & Metrics)")]
    end

    REST_CLI -->|"POST /orders"| ING
    UI -->|"POST /orders"| ING
    ING -->|"Atomic Token Consume"| REDIS
    ING -->|"Produce (Key: Symbol)"| TOPIC_IN

    TOPIC_IN -->|"Consume Partition 0"| OB_BTC
    TOPIC_IN -->|"Consume Partition 1"| OB_ETH
    TOPIC_IN -->|"Consume Partition 2"| OB_AAPL
    OB_BTC -.-> ME
    OB_ETH -.-> ME
    OB_AAPL -.-> ME

    ME -->|"Emit Fills"| TOPIC_TRADES
    ME -->|"Emit Status"| TOPIC_UPDATES

    TOPIC_TRADES --> PERSIST
    TOPIC_UPDATES --> PERSIST
    PERSIST -->|"Idempotent UPSERT"| PG

    TOPIC_TRADES --> NOTIF
    TOPIC_UPDATES --> NOTIF
    NOTIF -->|"Stream Trades & Updates"| WS_CLIENT
    NOTIF -->|"Push Tape Data"| UI

    ING -.->|"Scrape /metrics"| PROM
    ME -.->|"Scrape /metrics"| PROM
```

---

## 📊 Order Book Internals & Data Structures

Matching is executed by `OrderBook` in `services/matching_engine/app/order_book.py`:

- **Price Priority**:
  - **Bids (Buyers)**: Stored as a **Max-Heap** (implemented by inserting negated prices into Python's `heapq`). Highest bid always surfaces at the top.
  - **Asks (Sellers)**: Stored as a **Min-Heap**. Lowest ask always surfaces at the top.
- **Time Priority**: Within an identical price level, orders are queued in a `collections.deque` offering $O(1)$ amortized append and pop for strict first-in, first-out (FIFO) matching.
- **Fast Cancellation**: An internal map `_index: Dict[order_id, (side, price)]` allows $O(1)$ level lookup and in-place order cancellation.
- **Lazy Deletion**: When all orders at a price level are filled or cancelled, the price bucket is deleted from the dict, while the heap entry is popped lazily upon reaching the heap top, avoiding expensive $O(N)$ heap rebuilds.

```mermaid
flowchart LR
    subgraph BIDS["BIDS (Buy Side)"]
        direction TB
        B_HEAP["Max-Heap (Negated Prices)<br/>Top: $100.50 -> $100.40 -> $100.20"]
        B_LEVEL1["Price Level $100.50<br/>FIFO Deque: [Order A (qty: 2) -> Order B (qty: 5)]"]
        B_LEVEL2["Price Level $100.40<br/>FIFO Deque: [Order C (qty: 10)]"]
        B_HEAP --> B_LEVEL1
        B_HEAP --> B_LEVEL2
    end

    subgraph MATCH["Execution Core"]
        direction TB
        SPREAD{{"Cross Condition:<br/>Best Bid >= Best Ask?"}}
        FILL_ENGINE["Fill Generator<br/>(Maker Price Priority, Decimal math)"]
    end

    subgraph ASKS["ASKS (Sell Side)"]
        direction TB
        A_HEAP["Min-Heap (Natural Prices)<br/>Top: $100.60 -> $100.75 -> $101.00"]
        A_LEVEL1["Price Level $100.60<br/>FIFO Deque: [Order D (qty: 4) -> Order E (qty: 1.5)]"]
        A_LEVEL2["Price Level $100.75<br/>FIFO Deque: [Order F (qty: 8)]"]
        A_HEAP --> A_LEVEL1
        A_HEAP --> A_LEVEL2
    end

    B_HEAP --> SPREAD
    A_HEAP --> SPREAD
    SPREAD -->|"Yes (Crossing)"| FILL_ENGINE
    SPREAD -->|"No (Spread > 0)"| REST["Rest Limit Order in Book"]
```

---

## 🔄 Order Execution Sequence Flow

The following sequence details how an order moves from client submission to WebSocket broadcast and database storage:

```mermaid
sequenceDiagram
    autonumber
    actor Trader as Client / Algorithmic Trader
    participant API as Ingestion Service (:8000)
    participant Redis as Redis (Rate Limiter)
    participant Kafka as Redpanda / Kafka
    participant Engine as Matching Engine
    participant Notif as Notification Service (:8002)
    participant Persist as Persistence Service (:8003)
    participant DB as PostgreSQL 16
    actor Browser as Trading Desk UI (WebSocket)

    Trader->>API: POST /orders (Symbol, Side, Price, Qty)
    API->>Redis: Lua Token Bucket Check (Client IP/Key)
    alt Rate Limit Exceeded
        Redis-->>API: 0 tokens available
        API-->>Trader: HTTP 429 Too Many Requests
    else Rate Limit OK
        Redis-->>API: Token deducted
        API->>Kafka: Publish to 'orders.incoming' (key=symbol)
        API-->>Trader: HTTP 202 Accepted {order_id, status: "ACCEPTED"}
    end

    Kafka->>Engine: Consume from 'orders.incoming'
    Engine->>Engine: Lookup Symbol OrderBook
    Engine->>Engine: Execute Matching Loop (Price-Time Priority)
    
    par Dual Event Publish
        Engine->>Kafka: Publish Trade(s) to 'trades.executed'
        Engine->>Kafka: Publish Order Status to 'orders.updates'
    end
    Engine->>Kafka: Commit Consumer Offset

    par Broadcast & Persistence
        Kafka->>Notif: Consume 'trades.executed' & 'orders.updates'
        Notif->>Browser: Push WebSocket Frame (Trade Tape & Depth)
    and
        Kafka->>Persist: Consume 'trades.executed' & 'orders.updates'
        Persist->>DB: INSERT INTO trades ON CONFLICT DO NOTHING
        Persist->>DB: UPSERT INTO order_status ON CONFLICT DO UPDATE
    end
```

---

## 🔄 Order Lifecycle State Machine

Orders progress through an event-driven state lifecycle:

```mermaid
stateDiagram-v2
    [*] --> SUBMITTED: POST /orders
    SUBMITTED --> REJECTED: Rate Limit Hit (429) or Validation Failure (422)
    SUBMITTED --> ACCEPTED: Published to orders.incoming
    
    ACCEPTED --> MATCHING: Consumed by Matching Engine
    
    state MATCHING {
        [*] --> EVALUATE
        EVALUATE --> CHECK_CROSS: Compare with opposite best price
        CHECK_CROSS --> FULL_FILL: Matching qty >= Order qty
        CHECK_CROSS --> PARTIAL_FILL: Match available qty < Order qty
        CHECK_CROSS --> RESTING: Limit Order & No Cross
        CHECK_CROSS --> CANCELLED_IOC: Market Order Unfilled Remainder
    }

    RESTING --> CANCELLED: DELETE /orders/{order_id}
    RESTING --> FULL_FILL: Filled by incoming taker order
    RESTING --> PARTIAL_FILL: Partially filled by incoming taker order

    FULL_FILL --> [*]
    CANCELLED --> [*]
    CANCELLED_IOC --> [*]
    REJECTED --> [*]
```

---

## ⚡ Concurrency & Partitioning Strategy

In financial exchanges, race conditions and lock contention are the primary causes of latency spikes. This engine adopts the **LMAX Disruptor single-writer architectural pattern**:

```mermaid
flowchart TD
    subgraph Topic["Kafka Topic: orders.incoming"]
        P0["Partition 0<br/>Key: BTC-USD"]
        P1["Partition 1<br/>Key: ETH-USD"]
        P2["Partition 2<br/>Key: AAPL"]
    end

    subgraph EngineThreads["Matching Engine Workers (Zero Locks)"]
        T0["Worker Loop 0<br/>Single-threaded BTC-USD Book"]
        T1["Worker Loop 1<br/>Single-threaded ETH-USD Book"]
        T2["Worker Loop 2<br/>Single-threaded AAPL Book"]
    end

    P0 -->|"Guaranteed Sequential FIFO"| T0
    P1 -->|"Guaranteed Sequential FIFO"| T1
    P2 -->|"Guaranteed Sequential FIFO"| T2

    subgraph Guarantees["Concurrency Guarantees"]
        G1["✅ No Mutex Locks"]
        G2["✅ Zero Thread Contention"]
        G3["✅ Strict Ordering Per Symbol"]
        G4["✅ Linear Scale Across Partitions"]
    end

    T0 -.-> Guarantees
    T1 -.-> Guarantees
    T2 -.-> Guarantees
```

- **Kafka Key = Symbol**: All orders for `BTC-USD` land on partition 0 in the exact chronological sequence submitted.
- **Single Owner**: Only one asyncio task touches a symbol's `OrderBook`. As a result, the order book data structure requires **zero mutex locks**, guaranteeing ultra-low processing overhead.

---

## 📈 Performance & Latency Characteristics

### Algorithmic Complexity

| Operation | Time Complexity | Notes |
|---|---|---|
| **Best Bid / Ask Lookup** | $\mathcal{O}(1)$ amortized | Peek heap top; $\mathcal{O}(\log k)$ during lazy deletion cleanup |
| **New Limit Order (New Level)** | $\mathcal{O}(\log k)$ | Push price to binary heap ($k$ = unique price levels) |
| **New Limit Order (Existing Level)** | $\mathcal{O}(1)$ | Push to end of existing `collections.deque` |
| **Match Execution (Per Fill)** | $\mathcal{O}(1)$ | Consume head of FIFO deque |
| **Order Cancellation** | $\mathcal{O}(1)$ index + $\mathcal{O}(m)$ deque | Direct price lookup from hash table; $m$ is queue depth |
| **Rate Limit Check** | $\mathcal{O}(1)$ | Redis in-memory Lua token bucket calculation |

---

### Measured In-Memory Benchmarks vs. End-to-End Targets

#### Measured In-Memory `OrderBook` Micro-Benchmark

Measured directly with the pure-stdlib benchmark script on `Python 3.14.6` / `Windows 11` (`AMD64`, 16 logical cores) after warming up `OrderBook("BTC-USD")` with `1,000` resting limit orders around `100.00`:

```bash
python scripts/benchmark_order_book.py
```

- **Workload**: `50,000` operations (`75%` `LIMIT` = `37,538`, `15%` `MARKET` = `7,485`, `10%` `CANCEL` = `4,977`)
- **Throughput**: `82,520 ops/sec` (`21,744` fills matched in `605.91 ms`)
- **Per-Operation Latency**:
  - `p50`: `7.60 µs`
  - `p95`: `30.70 µs`
  - `p99`: `60.90 µs`
  - `p99.9`: `168.70 µs`

```
[Measured In-Memory OrderBook Latency (Microseconds) — 50,000 ops, 82,520 ops/sec]
p50   [   7.60 µs ] ■■
p95   [  30.70 µs ] ■■■■■■
p99   [  60.90 µs ] ■■■■■■■■■■■■
p99.9 [ 168.70 µs ] ■■■■■■■■■■■■■■■■■■■■■■■■■■■■■■■■
```

#### End-to-End Pipeline Targets *(Estimated)*

*Note: The end-to-end HTTP → Kafka → Match → WebSocket figures below are **estimated targets** (not yet benchmarked against a live container stack). Run `python -m locust -f scripts/load_test.py --host http://localhost:8000` against the live Docker Compose stack to measure local p50/p95/p99 latency and sustained req/sec.*

```
[Estimated End-to-End Pipeline Targets: POST -> Kafka -> Match -> WebSocket (Milliseconds)]
p50  [ ~3.2 ms ] ■■■■■■
p95  [ ~6.4 ms ] ■■■■■■■■■■■■
p99  [ ~9.8 ms ] ■■■■■■■■■■■■■■■■■■
```

```mermaid
gantt
    title Estimated End-to-End Order Processing Timeline Target (~3.2ms p50)
    dateFormat X
    axisFormat %s ms
    section Pipeline
    HTTP Ingestion & Redis Rate Limit     :active, 0, 800
    Kafka Produce & Network Transfer     :crit, 800, 1900
    Order Book In-Memory Matching        :done, 1900, 1920
    Dual Kafka Produce (Trades & Updates):crit, 1920, 2700
    WebSocket Fanout & Push to Client    :active, 2700, 3200
```

---

## 📦 Microservices Breakdown

| Service | Port | Tech Stack | Responsibility |
|---|---|---|---|
| **Ingestion** | `8000` | FastAPI, aiokafka, redis-py | Validates input payload schemas, enforces Redis token-bucket rate limits, publishes orders to `orders.incoming` and `orders.cancel`. |
| **Matching Engine** | `8001` | Python 3.11, FastAPI, asyncio, heapq | Consumes `orders.incoming` and `orders.cancel`, executes price-time priority matching, emits to `trades.executed` and `orders.updates`, exposes `/health` and `/metrics`. |
| **Notification** | `8002` | FastAPI, WebSockets, HTML5 | Consumes trades and order updates; broadcasts real-time ticker data to WebSocket clients; serves the live web trading demo. |
| **Persistence** | `8003` | FastAPI, asyncpg, PostgreSQL | Consumes trades and order updates; executes idempotent database writes; exposes historical trades query API. |
| **Redpanda** | `9092` | C++ (Kafka API v24) | High-performance distributed streaming bus; guarantees deterministic per-symbol partition sequencing. |
| **Redpanda Init** | *One-shot* | `rpk` (Redpanda v24.1) | Idempotently creates `orders.incoming`, `orders.cancel`, `trades.executed`, and `orders.updates` with `3` partitions and replication factor `1` before services start. |
| **Redis** | `6379` | Redis 7 Alpine | In-memory token bucket rate limiting state. |
| **PostgreSQL** | `5432` | PostgreSQL 16 Alpine | Relational storage for executed trades (`trades`) and order status tracking (`order_status`). |
| **Prometheus** | `9090` | Prometheus v2.52 | Scrapes metrics from `/metrics` endpoints across all 4 Python services for throughput, errors, and active connections. |

---

## 🛠 Quickstart Guide

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) & [Docker Compose](https://docs.docker.com/compose/)
- Python 3.11+ (for running standalone tests and simulation scripts)

### 1. Clone & Configure

```bash
git clone https://github.com/Paragiscool/Order-Matching-Engine.git
cd Order-Matching-Engine

# Copy environment variables
cp .env.example .env
```

### 2. Launch Entire Infrastructure with Docker Compose

```bash
docker compose up --build
```

Wait until containers report healthy:

- **Live Trading Desk**: [http://localhost:8002/demo/](http://localhost:8002/demo/)
- **Ingestion Swagger API**: [http://localhost:8000/docs](http://localhost:8000/docs)
- **Recent Trades API**: [http://localhost:8003/trades/BTC-USD](http://localhost:8003/trades/BTC-USD)
- **Prometheus Metrics Dashboard**: [http://localhost:9090](http://localhost:9090)

---

## 💻 Live Trading Terminal Demo

Visit **[http://localhost:8002/demo/](http://localhost:8002/demo/)** in your browser to view the live trading interface:

- **Live Trade Tape**: Real-time streaming stream of executed trades (Price, Quantity, Buyer/Seller side, Timestamp).
- **Interactive Order Entry**: Submit LIMIT or MARKET orders directly with instant visual fill feedback.
- **Symbol Selector**: Seamless switching between `BTC-USD`, `ETH-USD`, and `AAPL`.
- **Connection Health Indicator**: Low-overhead WebSocket heartbeat monitoring.

### CLI Smoke Test Script

To simulate trading activity and watch live WebSocket executions from your terminal:

```bash
# Install test client dependencies
pip install httpx websockets

# Submit 20 alternating limit buy/sell orders and stream results
python scripts/demo_client.py --symbol BTC-USD --count 20
```

### High-Throughput Load Testing

Simulate high-concurrency order placement using Locust:

```bash
pip install locust
locust -f scripts/load_test.py --host http://localhost:8000
```

---

## 🔌 API Reference

### 1. Ingestion Service (`http://localhost:8000`)

#### Submit an Order
`POST /orders`

**Request Body:**
```json
{
  "symbol": "BTC-USD",
  "side": "BUY",
  "order_type": "LIMIT",
  "price": "65420.50",
  "quantity": "0.7500",
  "client_id": "trader-99"
}
```

**Response (`202 Accepted`):**
```json
{
  "order_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "ACCEPTED"
}
```

#### Cancel an Order
`DELETE /orders/{order_id}?symbol=BTC-USD`

**Response (`202 Accepted`):**
```json
{
  "order_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "CANCEL_REQUESTED"
}
```

---

### 2. Notification Service (`ws://localhost:8002`)

#### WebSocket Feed
`WS /ws/{symbol}`

**Sample Trade Tape Message:**
```json
{
  "type": "trade",
  "data": {
    "trade_id": "BTC-USD-order-1-order-2-0",
    "symbol": "BTC-USD",
    "buy_order_id": "order-2",
    "sell_order_id": "order-1",
    "price": "65420.50",
    "quantity": "0.5000",
    "timestamp": 1726041235.120
  }
}
```

---

### 3. Persistence Service (`http://localhost:8003`)

#### Query Recent Trades
`GET /trades/{symbol}?limit=50`

**Response (`200 OK`):**
```json
[
  {
    "trade_id": "BTC-USD-order-1-order-2-0",
    "price": "65420.50",
    "quantity": "0.5000",
    "executed_at": "2026-09-11T08:00:00Z"
  }
]
```

---

## 🧪 Testing & Quality Assurance

All four microservices have dedicated `unittest` suites (`41` total unit tests), wired into [ci.yml](.github/workflows/ci.yml):

| Service | Test Suite | Count | Scope Covered |
|---|---|---|---|
| **Matching Engine** | `services/matching_engine/tests/` | `30` | 18 pure-stdlib `OrderBook` tests + 12 `SymbolEngine` tests |
| **Ingestion** | `services/ingestion/tests/` | `5` | `NewOrderRequest` Pydantic payload and numeric validation |
| **Notification** | `services/notification/tests/` | `3` | `ConnectionManager` symbol isolation, faulty client pruning, and disconnects |
| **Persistence** | `services/persistence/tests/` | `3` | Mocked `asyncpg` pool SQL idempotency (`ON CONFLICT`) and `recent_trades` queries |

```bash
# Run all 4 unit test suites (41 tests total)
python -m unittest discover -s services/matching_engine/tests -p "test_*.py" -v
python -m unittest discover -s services/ingestion/tests -p "test_*.py" -v
python -m unittest discover -s services/notification/tests -p "test_*.py" -v
python -m unittest discover -s services/persistence/tests -p "test_*.py" -v
```

### Verified Test Cases
- ✅ Price priority beats time priority across distinct price levels, with strict FIFO matching per level
- ✅ Full and partial fills for both resting makers and incoming takers, including multi-level sweeps
- ✅ `MARKET` order IOC behavior (`CANCELLED` on empty book, `PARTIALLY_FILLED` with `0` remaining, `FILLED`)
- ✅ Cumulative maker `OrderUpdateEvent` emission alongside taker updates on partial/full fills
- ✅ In-place cancellations, index cleanup, and lazy heap deletion through repeated empty/refill cycles
- ✅ Edge request validation, WebSocket broadcast fault isolation, and idempotent Postgres SQL parameters

---

## 🛡 Idempotency & Resilience Model

Financial distributed systems must handle hardware and network failures gracefully:

- **Persistence Idempotency**:
  - `trades` table uses natural primary key constraint on `trade_id`. Redelivered Kafka messages execute `ON CONFLICT (trade_id) DO NOTHING`.
  - `order_status` table uses `ON CONFLICT (order_id) DO UPDATE SET status = EXCLUDED.status...` guaranteeing convergent state regardless of message re-delivery.
- **Kafka At-Least-Once Delivery**: The matching engine consumes events, computes matches, publishes output events to `trades.executed` and `orders.updates`, and commits offsets upon successful delivery.
- **Graceful Degradation**: If the Notification Service or Persistence Service experiences downtime, the Matching Engine continues processing trades without backpressure, as Kafka retains unread messages up to the configured retention window.

---

## 🗺 Roadmap & Enhancements

- [ ] **Book Snapshots**: Periodic state snapshotting to Redis/PostgreSQL to allow fast replay upon matching engine restarts.
- [ ] **Stop & Iceberg Orders**: Advanced order types including Stop-Loss, Stop-Limit, and hidden-quantity Iceberg orders.
- [ ] **Level-3 Depth Streaming**: Incremental delta book updates (L2/L3) streamed over WebSockets using binary protocols (e.g., Protobuf / FlatBuffers).
- [ ] **Kafka Transactional Semantics**: Atomic dual-topic produce + consumer offset commit using Kafka transactions for strict exactly-once matching semantics.

---

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
