-- Trade ledger. trade_id is deterministic (derived from the matching
-- engine's fill), which is what lets the persistence service's
-- ON CONFLICT DO NOTHING give real idempotency on redelivery.
CREATE TABLE IF NOT EXISTS trades (
    trade_id        VARCHAR(128) PRIMARY KEY,
    symbol          VARCHAR(16) NOT NULL,
    buy_order_id    VARCHAR(64) NOT NULL,
    sell_order_id   VARCHAR(64) NOT NULL,
    price           NUMERIC(18, 8) NOT NULL,
    quantity        NUMERIC(18, 8) NOT NULL,
    executed_at     TIMESTAMPTZ NOT NULL,
    inserted_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_trades_symbol_time ON trades (symbol, executed_at DESC);

-- NOTE on scaling this table: at real volume you'd range-partition this by
-- executed_at (e.g. monthly) rather than relying on a single growing table
-- plus index. See docs/interview_talking_points.md for the trade-off
-- discussion — deliberately left as a stretch goal rather than built here,
-- since native partition management (pg_partman or manual partition
-- creation) adds real operational complexity for a project this size.

-- Lightweight order status tracker. This is NOT a full order record (it has
-- no side/price/type) — it only tracks what orders.updates reports. A fuller
-- `orders` table would additionally consume orders.incoming; see PLAN.md.
CREATE TABLE IF NOT EXISTS order_status (
    order_id            VARCHAR(64) PRIMARY KEY,
    symbol              VARCHAR(16) NOT NULL,
    status              VARCHAR(24) NOT NULL,
    filled_quantity     NUMERIC(18, 8) NOT NULL DEFAULT 0,
    remaining_quantity  NUMERIC(18, 8) NOT NULL DEFAULT 0,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_order_status_symbol ON order_status (symbol, status);
